package storebuild_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

// The documents and values the tests of the stores of the connections use.
const (
	httpDocHead  = "version: 2\nconnections:\n  h:\n    type: http\n"
	httpURLLine  = "    url: \"https://files.example.com/control\"\n"
	envToken     = "TOKEN"
	caPath       = "/etc/ca.pem"
	pemText      = "PEM"
	keyCredsJSON = "credentialsJson"
	gcsDocHead   = "version: 2\nconnections:\n  g:\n    type: googleStorage\n    bucket: control\n"
	azDocHead    = "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    accountName: acct\n" +
		"    container: control\n"
	tcAccountkey = "accountKey"
	flagFileKey  = "flags/a.yaml"
)

const caBundleKey = "tls.caBundleFile"

// The names of the rows that the failure tests of several kinds have in common.
const (
	rowSecretUnset      = "a variable that is not set"
	rowBundleUnreadable = "a bundle that cannot be read"
)

var errNoFile = errors.New("file does not exist")

// envMap is an injected environment.
type envMap map[string]string

// fileMap is an injected file system.
type fileMap map[string]string

type countingRT struct {
	next  http.RoundTripper
	calls atomic.Int32
}

func (e envMap) lookup(name string) (string, bool) {
	v, ok := e[name]

	return v, ok
}

func (f fileMap) read(name string) ([]byte, error) {
	if content, ok := f[name]; ok {
		return []byte(content), nil
	}

	return nil, errNoFile
}

func options(env envMap, files fileMap) bootstrap.LoadOptions {
	return bootstrap.LoadOptions{
		LookupEnv:          env.lookup,
		ReadFile:           files.read,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
}

// assertStoreRefused checks that the build of a store was refused: no store, an error that says wantContain and holds
// no secret (the canary), and the error wantErr when there is one.
func assertStoreRefused(t *testing.T, store any, err error, wantContain string, wantErr error) {
	t.Helper()

	require.Error(t, err)
	assert.Nil(t, store)
	assert.Contains(t, err.Error(), wantContain)
	assert.NotContains(t, err.Error(), "CANARY")

	if wantErr != nil {
		require.ErrorIs(t, err, wantErr)
	}
}

// TestHTTPConnection_StoreConfig: the secrets are read where the file says, the CA bundle through the injected file
// reader, and every setting reaches the store.
func TestHTTPConnection_StoreConfig(t *testing.T) {
	t.Parallel()

	const doc = httpDocHead + httpURLLine + `    allowCleartext: false
    headers: {Authorization: {fromEnv: TOKEN}, X-Team: {fromFile: /run/team}}
    tls: {caBundleFile: /etc/ca.pem, minVersion: "1.3"}
    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}
    maxRedirects: 5
`

	opts := options(
		envMap{envToken: "Bearer " + canaryToken()},
		fileMap{"/run/team": "blue\n", caPath: pemText},
	)

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	got, err := storebuild.HTTPConfig(cfg.Connections["h"].HTTP, opts)
	require.NoError(t, err)

	assert.Equal(t, &httpstore.Config{
		BaseURL:     "https://files.example.com/control",
		Headers:     map[string]string{"Authorization": "Bearer " + canaryToken(), "X-Team": "blue"},
		CABundlePEM: []byte(pemText), MinTLSVersion: tls.VersionTLS13,
		ConnectTimeout: 2 * time.Second, HeaderTimeout: 5 * time.Second, RequestTimeout: 9 * time.Second,
		MaxRedirects: 5,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		DialContext:      nil,
		RoundTripper:     nil,
		Authorize:        nil,
		Reject:           nil,
		Now:              nil,
		ListingBody:      nil,
		Client:           nil,
		Accept:           "",
		Query:            "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		MaxRetryAfter:    0,
		AllowCleartext:   false,
		RateLimitHeaders: false,
		KeyAsSegment:     false,
	}, got)
}

func TestHTTPConnection_StoreConfigFailures(t *testing.T) {
	t.Parallel()

	const doc = httpDocHead + httpURLLine + "    headers: {Authorization: {fromEnv: TOKEN}}\n" +
		"    tls: {caBundleFile: /etc/ca.pem}\n"

	tests := []struct {
		name        string
		opts        bootstrap.LoadOptions
		wantErr     error
		wantContain string
	}{
		{
			name: rowSecretUnset, opts: options(envMap{}, fileMap{caPath: pemText}),
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: "headers.Authorization",
		},
		{
			name: rowBundleUnreadable, opts: options(envMap{envToken: canaryToken()}, fileMap{}),
			wantContain: caBundleKey,
		},
		{
			name: "an empty bundle", opts: options(envMap{envToken: "x"}, fileMap{caPath: ""}),
			wantErr: objectstore.ErrInvalidConfig, wantContain: caBundleKey,
		},
		{
			name: "a bundle of blanks", opts: options(envMap{envToken: "x"}, fileMap{caPath: " \n"}),
			wantErr: objectstore.ErrInvalidConfig, wantContain: caBundleKey,
		},
		{
			name: "no file reader",
			opts: bootstrap.LoadOptions{
				LookupEnv:          envMap{envToken: canaryToken()}.lookup,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			},
			wantErr:     bootstrap.ErrNoReader,
			wantContain: caBundleKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse(
				[]byte(doc),
				nil,
				options(envMap{envToken: "x"}, fileMap{caPath: pemText}),
			)
			require.NoError(t, err)

			store, err := storebuild.HTTP(cfg.Connections["h"].HTTP, tt.opts, tracing.Providers{})

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)
			assert.NotContains(t, err.Error(), "CANARY")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}

	t.Run("a bundle with no certificate is refused when the store is built", func(t *testing.T) {
		t.Parallel()

		opts := options(envMap{envToken: "x"}, fileMap{caPath: "not pem"})

		cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
		require.NoError(t, err)

		_, err = storebuild.HTTP(cfg.Connections["h"].HTTP, opts, tracing.Providers{})

		require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
	})
}

// TestCloudConnection_Stores: the secrets are read where the file says, an empty one is refused, and the stores are
// built with the settings (the printed store holds the bucket or the container only).
func TestCloudConnection_Stores(t *testing.T) {
	t.Parallel()

	good := azKeyBase64()
	gcsLoad := func(env envMap, files fileMap) (any, error) {
		opts := options(env, files)

		cfg, err := bootstrap.Parse(
			[]byte(gcsDocHead+"    endpoint: http://127.0.0.1:1/\n    credentialsJson: {fromEnv: TOKEN}\n"),
			nil,
			options(envMap{envToken: "x"}, nil),
		)
		require.NoError(t, err)

		return storebuild.GCS(t.Context(), cfg.Connections["g"].Cloud.Google, opts, tracing.Providers{}, nil)
	}
	azLoad := func(env envMap, files fileMap) (any, error) {
		opts := options(env, files)

		cfg, err := bootstrap.Parse(
			[]byte(azDocHead+"    endpoint: http://127.0.0.1:1/acct\n    accountKey: {fromEnv: TOKEN}\n"),
			nil,
			options(envMap{envToken: "x"}, nil),
		)
		require.NoError(t, err)

		return storebuild.Azure(cfg.Connections["g"].Cloud.Azure, opts, tracing.Providers{})
	}

	tests := []struct {
		name        string
		load        func(envMap, fileMap) (any, error)
		env         envMap
		wantErr     error
		wantContain string
		wantPrint   string
	}{
		{name: "azure, a key", load: azLoad, env: envMap{envToken: good}, wantPrint: "AzureBlobStore{control}"},
		{
			name: "azure, a variable that is not set", load: azLoad, env: envMap{},
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: tcAccountkey,
		},
		{
			name: "azure, an empty variable", load: azLoad, env: envMap{envToken: " \n"},
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: tcAccountkey,
		},
		{
			name:        "azure, a key that is not base64",
			load:        azLoad,
			env:         envMap{envToken: testsecret.Decode("Q0FOQVJZIQ==")},
			wantErr:     objectstore.ErrInvalidConfig,
			wantContain: "the account key is not valid",
		},
		{
			name: "gcs, a variable that is not set", load: gcsLoad, env: envMap{},
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: keyCredsJSON,
		},
		{
			name: "gcs, an empty variable", load: gcsLoad, env: envMap{envToken: ""},
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: keyCredsJSON,
		},
		{
			name:        "gcs, a key file that is no key file",
			load:        gcsLoad,
			env:         envMap{envToken: "CANARY"},
			wantErr:     objectstore.ErrInvalidConfig,
			wantContain: "not a service account key file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := tt.load(tt.env, fileMap{})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, tt.wantPrint, fmt.Sprintf("%v", store))

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
			assert.Contains(t, err.Error(), tt.wantContain)
			assert.NotContains(t, err.Error(), "CANARY")
		})
	}
}

func azKeyBase64() string {
	return testsecret.Decode("Ym05MExXRXRjbVZoYkMxclpYaz0=")
}

// canaryToken returns the fake value that the tests use.
func canaryToken() string {
	return testsecret.Decode("dG9rZW4tQ0FOQVJZLXZhbHVl")
}

// WithRoundTripper routes Azure Blob requests through the given transport, and a nil transport leaves the store with
// its own.
func TestAzure_WithRoundTripper(t *testing.T) {
	t.Parallel()

	backend := cloudfake.NewAzure("")
	require.NoError(t, backend.Put(flagFileKey, []byte("name: a\n")))

	network := memhttp.New()
	network.Handle("azure.test", backend)

	opts := options(envMap{envToken: cloudfake.AzureKey()}, nil)
	doc := "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n" +
		"    accountName: " + cloudfake.AzureAccount + "\n" +
		"    container: " + cloudfake.AzureContainer + "\n" +
		"    endpoint: " + backend.Endpoint("https://azure.test") + "\n" +
		"    accountKey: {fromEnv: TOKEN}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.Azure(
		cfg.Connections["g"].Cloud.Azure, opts, tracing.Providers{}, storebuild.WithRoundTripper(network),
	)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: flagFileKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
	assert.NotEmpty(t, network.Requests())

	plain, err := storebuild.Azure(
		cfg.Connections["g"].Cloud.Azure, opts, tracing.Providers{}, storebuild.WithRoundTripper(nil),
	)
	require.NoError(t, err)
	t.Cleanup(plain.CloseIdleConnections)

	_, err = plain.Get(t.Context(), objectstore.GetRequest{Key: flagFileKey, Limit: 1 << 20})
	require.Error(t, err, "its own transport has no host azure.test")
	assert.Len(t, network.Requests(), 1, "the nil transport did not reach the network")
}

// WithRoundTripper routes ConfigMap requests through the given transport, and a nil transport leaves the store with
// its own.
func TestConfigMap_WithRoundTripper(t *testing.T) {
	t.Parallel()

	api := kubefake.New()
	api.Create("flags", "sets", map[string]string{flagFileKey: "name: a\n"})

	network := memhttp.New()
	network.HandleStream("kube.test", api)

	opts := options(envMap{}, nil)
	doc := "version: 2\nconnections:\n  k:\n    type: kubernetesConfigMap\n" +
		"    namespace: flags\n    configMap: sets\n    endpoint: https://kube.test\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.ConfigMap(
		cfg.Connections["k"].Cloud.ConfigMap, opts, tracing.Providers{}, nil, storebuild.WithRoundTripper(network),
	)
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: flagFileKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
	assert.NotEmpty(t, network.Requests())

	plain, err := storebuild.ConfigMap(
		cfg.Connections["k"].Cloud.ConfigMap, opts, tracing.Providers{}, nil, storebuild.WithRoundTripper(nil),
	)
	require.NoError(t, err)
	t.Cleanup(plain.CloseIdleConnections)

	_, err = plain.Get(t.Context(), objectstore.GetRequest{Key: flagFileKey, Limit: 1 << 20})
	require.Error(t, err, "its own transport has no host kube.test")
	assert.Len(t, network.Requests(), 1, "the nil transport did not reach the network")
}

func (c *countingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	c.calls.Add(1)

	resp, err := c.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	return resp, nil
}

// WithRoundTripper routes GCS requests through the given transport, and a nil transport leaves the store with its own.
func TestGCS_WithRoundTripper(t *testing.T) {
	t.Parallel()

	server, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: "flags"})
	server.CreateObject(fakestorage.Object{
		BucketName: "flags", Name: flagFileKey, Content: []byte("name: a\n"),
	})

	wire := &countingRT{next: server.HTTPClient().Transport}
	opts := options(envMap{}, nil)
	doc := "version: 2\nconnections:\n  g:\n    type: googleStorage\n" +
		"    bucket: flags\n    endpoint: https://gcs.test/storage/v1/\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	store, err := storebuild.GCS(
		t.Context(),
		cfg.Connections["g"].Cloud.Google,
		opts,
		tracing.Providers{},
		nil,
		storebuild.WithRoundTripper(wire),
	)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: flagFileKey, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "name: a\n", string(obj.Bytes))
	assert.Equal(t, int32(1), wire.calls.Load())

	// nil WithRoundTripper falls back to the store's own transport builder (which validates Client without dialing)
	cfg.Connections["g"].Cloud.Google.Client = map[string]any{"proxy": "x"}

	_, err = storebuild.GCS(
		t.Context(),
		cfg.Connections["g"].Cloud.Google,
		opts,
		tracing.Providers{},
		nil,
		storebuild.WithRoundTripper(nil),
	)
	require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
	assert.Equal(t, int32(1), wire.calls.Load())
}
