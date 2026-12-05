//go:build docker

package azurestore_test

import (
	"crypto/rand"
	"fmt"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/azure/azurite"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

const azuriteImage = "mcr.microsoft.com/azure-storage/azurite:3.38.0"

// azuriteBackend writes through the Blob service of the emulator. It cannot arrange a fault or a stalled answer: the
// emulator is not in the way of the requests, and the fake covers those cases.
type azuriteBackend struct {
	client    *azblob.Client
	tb        testing.TB
	container string
}

var _ storetest.Backend = (*azuriteBackend)(nil)

func (b *azuriteBackend) Put(key string, content []byte) error {
	_, err := b.client.UploadBuffer(b.tb.Context(), b.container, key, content, nil)
	if err != nil {
		return fmt.Errorf("upload %s: %w", key, err)
	}

	return nil
}

func (b *azuriteBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *azuriteBackend) Delete(key string) error {
	_, err := b.client.DeleteBlob(b.tb.Context(), b.container, key, nil)
	if err != nil {
		return fmt.Errorf("delete %s: %w", key, err)
	}

	return nil
}

func (*azuriteBackend) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (*azuriteBackend) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*azuriteBackend) HangBody(string) (*storetest.Hang, error) {
	return nil, storetest.ErrUnsupported
}

func (b *azuriteBackend) PutVersion(key string, content []byte) (string, error) {
	resp, err := b.client.UploadBuffer(b.tb.Context(), b.container, key, content, nil)
	if err != nil {
		return "", fmt.Errorf("upload %s: %w", key, err)
	}

	if resp.VersionID == nil {
		return "", storetest.ErrUnsupported
	}

	return *resp.VersionID, nil
}

func azuriteWaivers() storetest.Waivers {
	const reason = "the emulator is not in the way of the requests: the fake of the service covers it"

	const noVersions = "the emulator has no versions: it ignores a version id, the fake of the service covers it"

	return storetest.CloudWaivers().With(storetest.CapVersions, noVersions).With(storetest.CapVersionCheck, noVersions).
		With(storetest.CapDeny, reason).With(storetest.CapTransient, reason).With(storetest.CapThrottle, reason).
		With(storetest.CapHang, reason).With(storetest.CapHangBody, reason)
}

// azurite is the running emulator: every fixture is a container of its own.
type azuriteEmulator struct {
	client  *azblob.Client
	service string
}

// container makes a container of its own and returns its name.
func (e *azuriteEmulator) container(t *testing.T) string {
	t.Helper()

	name := "c" + strings.ToLower(rand.Text())
	_, err := e.client.CreateContainer(t.Context(), name, nil)
	require.NoError(t, err)

	return name
}

// lister is a factory of listing fixtures with the prefix of the connection (empty: none).
func (e *azuriteEmulator) lister(prefix string) storetest.ListerFactory {
	return func(t *testing.T) storetest.ListerFixture {
		t.Helper()

		name := e.container(t)

		store, err := azurestore.New(&azurestore.Config{
			AccountName: azurite.AccountName, Container: name, Prefix: prefix, Endpoint: e.service,
			AccountKey: storekit.NewSecret(azurite.AccountKey),
		})
		require.NoError(t, err)
		t.Cleanup(store.CloseIdleConnections)

		backend := &azuriteBackend{client: e.client, tb: t, container: name}
		fix := storetest.ListerFixture{Store: store, Lister: store, Backend: backend}

		if prefix != "" {
			require.NoError(t, backend.Put(prefix+"-sibling/sets/z.yaml", []byte("z")))
			require.NoError(t, backend.Put("sets/outside.yaml", []byte("z")))

			fix.Backend = prefixedAzuriteBackend{azuriteBackend: backend, prefix: prefix + "/"}
		}

		return fix
	}
}

// prefixedAzuriteBackend writes below the prefix of the connection, as a publisher of the container does.
type prefixedAzuriteBackend struct {
	*azuriteBackend

	prefix string
}

func (b prefixedAzuriteBackend) Put(key string, content []byte) error {
	return b.azuriteBackend.Put(b.prefix+key, content)
}

func (b prefixedAzuriteBackend) Overwrite(key string, content []byte) error {
	return b.Put(key, content)
}

func (b prefixedAzuriteBackend) Delete(key string) error {
	return b.azuriteBackend.Delete(b.prefix + key)
}

// startAzurite runs the emulator.
func startAzurite(t *testing.T) *azuriteEmulator {
	t.Helper()

	emulator, err := azurite.Run(t.Context(), azuriteImage, testcontainers.WithCmd(
		"azurite", "--blobHost", "0.0.0.0", "--queueHost", "0.0.0.0", "--tableHost", "0.0.0.0", "--skipApiVersionCheck",
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, testcontainers.TerminateContainer(emulator)) })

	base, err := emulator.BlobServiceURL(t.Context())
	require.NoError(t, err)

	service := base + "/" + azurite.AccountName

	cred, err := azblob.NewSharedKeyCredential(azurite.AccountName, azurite.AccountKey)
	require.NoError(t, err)

	client, err := azblob.NewClientWithSharedKeyCredential(service, cred, nil)
	require.NoError(t, err)

	return &azuriteEmulator{client: client, service: service}
}

// fixture is a store on a container of its own.
func (e *azuriteEmulator) fixture(t *testing.T) storetest.Fixture {
	t.Helper()

	name := e.container(t)

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azurite.AccountName, Container: name, Endpoint: e.service,
		AccountKey: storekit.NewSecret(azurite.AccountKey),
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return storetest.Fixture{
		Store: store, Backend: &azuriteBackend{client: e.client, tb: t, container: name},
		Unsupported: azuriteWaivers(),
	}
}

// TestAzurite runs the store and the reader conformance suites against the Azurite emulator.
func TestAzurite(t *testing.T) {
	t.Parallel()

	emulator := startAzurite(t)
	fixture := emulator.fixture

	t.Run("store", func(t *testing.T) {
		t.Parallel()

		report := storetest.Run(t, "azurite", azuriteWaivers(), fixture)

		const (
			noVersions = "the emulator has no versions: it ignores a version id, the fake of the service covers it"
			noArrange  = "the emulator is not in the way of the requests: the fake of the service covers it"
		)

		assert.Equal(t, map[string]string{
			storetest.CaseContentAddressedETag:     "content-addressed-etag: " + storetest.ReasonCloudETag,
			"version-id-reads-an-older-version":    "versions: " + noVersions,
			"missing-version-is-not-found":         "version-check: " + noVersions,
			"denied-is-not-retryable":              "deny: " + noArrange,
			"transient-is-retryable":               "transient: " + noArrange,
			"throttled-is-retryable-and-throttled": "throttle: " + noArrange,
			"cancel-while-reading":                 "hang: " + noArrange,
			"deadline-while-reading":               "hang: " + noArrange,
			"cancel-leaves-nothing-behind":         "hang: " + noArrange,
			"cancel-while-reading-the-body":        "hang-body: " + noArrange,
		}, report.Unsupported)
		assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
	})

	t.Run("lister", func(t *testing.T) {
		t.Parallel()

		storetest.RunLister(t, "azurite", emulator.lister(""))
		storetest.RunLister(t, "azurite with a prefix", emulator.lister("teams/a"))
	})
	t.Run("client section", func(t *testing.T) {
		t.Parallel()

		// the smallest and the largest value of every range of the section, and the switches, serve a read
		for name, client := range map[string]map[string]any{
			"smallest": {
				"maxIdleConns": 0, "maxIdleConnsPerHost": 0, "maxConnsPerHost": 0, "idleConnTimeout": "0s",
				"tlsHandshakeTimeout": "0s", "responseHeaderTimeout": "0s", "expectContinueTimeout": "0s",
				"readBufferSize": 0, "writeBufferSize": 0,
			},
			"largest": {
				"maxIdleConns": 1024, "maxIdleConnsPerHost": 1024, "maxConnsPerHost": 1024, "idleConnTimeout": "24h",
				"tlsHandshakeTimeout": "1m", "responseHeaderTimeout": "1m", "expectContinueTimeout": "1m",
				"readBufferSize": 1048576, "writeBufferSize": 1048576,
			},
			"switches": {"disableKeepAlives": true, "forceAttemptHTTP2": false},
		} {
			container := emulator.container(t)
			backend := &azuriteBackend{client: emulator.client, tb: t, container: container}
			require.NoError(t, backend.Put("a.yaml", []byte("flags: {}")))

			store, err := azurestore.New(&azurestore.Config{
				AccountName: azurite.AccountName, Container: container, Endpoint: emulator.service,
				AccountKey: storekit.NewSecret(azurite.AccountKey), Client: client,
			})
			require.NoError(t, err, name)
			t.Cleanup(store.CloseIdleConnections)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "a.yaml", Limit: 1 << 10})
			require.NoError(t, err, name)
			assert.Equal(t, "flags: {}", string(obj.Bytes), name)
		}
	})
	t.Run("directory entries", func(t *testing.T) {
		t.Parallel()

		// the emulator has no hierarchical namespace: a blob with the metadata of a directory stands for its entry
		fix := emulator.lister("")(t)
		backend, ok := fix.Backend.(*azuriteBackend)
		require.True(t, ok)

		folder := "true"
		_, err := backend.client.UploadBuffer(t.Context(), backend.container, "sets", nil, &azblob.UploadBufferOptions{
			Metadata: map[string]*string{"hdi_isfolder": &folder},
		})
		require.NoError(t, err)
		require.NoError(t, backend.Put("sets/a.yaml", []byte("a")))

		page, err := fix.Lister.List(t.Context(), objectstore.ListRequest{Prefix: "sets"})
		require.NoError(t, err)
		require.Len(t, page.Entries, 1)
		assert.Equal(t, "sets/a.yaml", page.Entries[0].Key)
	})
}
