//go:build docker

package manifestreader_test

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

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/readertest"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/storetest"
)

const azuriteImage = "mcr.microsoft.com/azure-storage/azurite:3.35.0"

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

	return cloudWaivers().With(storetest.CapVersions, noVersions).With(storetest.CapVersionCheck, noVersions).
		With(storetest.CapDeny, reason).With(storetest.CapTransient, reason).With(storetest.CapThrottle, reason).
		With(storetest.CapHang, reason).With(storetest.CapHangBody, reason)
}

// startAzurite runs the emulator and returns the address of its blob service and a fixture factory: every fixture
// is a container of its own.
func startAzurite(t *testing.T) func(*testing.T) storetest.Fixture {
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

	return func(t *testing.T) storetest.Fixture {
		t.Helper()

		container := "c" + strings.ToLower(rand.Text())
		_, createErr := client.CreateContainer(t.Context(), container, nil)
		require.NoError(t, createErr)

		store, newErr := manifestreader.NewAzureBlobStore(&manifestreader.AzureBlobStoreConfig{
			AccountName: azurite.AccountName, Container: container, Endpoint: service,
			AccountKey: manifestreader.NewSecret(azurite.AccountKey),
		})
		require.NoError(t, newErr)
		t.Cleanup(store.CloseIdleConnections)

		return storetest.Fixture{
			Store: store, Backend: &azuriteBackend{client: client, tb: t, container: container},
			Unsupported: azuriteWaivers(),
		}
	}
}

// TestAzurite runs the store and the reader conformance suites against the Azurite emulator.
func TestAzurite(t *testing.T) {
	t.Parallel()

	fixture := startAzurite(t)

	t.Run("store", func(t *testing.T) {
		t.Parallel()

		report := storetest.Run(t, "azurite", azuriteWaivers(), fixture)

		const (
			noVersions = "the emulator has no versions: it ignores a version id, the fake of the service covers it"
			noArrange  = "the emulator is not in the way of the requests: the fake of the service covers it"
		)

		assert.Equal(t, map[string]string{
			caseContentAddressedName:               "content-addressed-etag: " + reasonCloudETag,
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
		assert.ElementsMatch(t, ranCases(report.Unsupported), report.Ran)
	})

	t.Run("reader", func(t *testing.T) {
		t.Parallel()

		readertest.Run(t, "azurite", fixture)
	})
}
