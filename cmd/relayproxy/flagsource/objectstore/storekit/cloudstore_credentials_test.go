package storekit_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

const (
	serviceAccountType = "service_account"
	keyType            = "type"
)

// TestNewGCSStore_TokenURI: the library sends the signed assertion to the token_uri of the key file, so a key whose
// token_uri is not a Google endpoint (or a loopback emulator) is refused at start, and the refusal quotes nothing.
func TestNewGCSStore_TokenURI(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		tokenURI string
		refused  bool
	}{
		{name: "google token endpoint", tokenURI: "https://oauth2.googleapis.com/token"},
		{name: "legacy accounts host", tokenURI: "https://accounts.google.com/o/oauth2/token"},
		{name: "legacy www host", tokenURI: "https://www.googleapis.com/oauth2/v4/token"},
		{name: "absent", tokenURI: ""},
		{name: "loopback emulator", tokenURI: "http://127.0.0.1:9/token"},
		{name: "another host", tokenURI: "https://attacker.example/token", refused: true},
		{name: "google name in the path", tokenURI: "https://attacker.example/oauth2.googleapis.com", refused: true},
		{name: "google name as a prefix", tokenURI: "https://evilgoogleapis.com/token", refused: true},
		{name: "userinfo", tokenURI: "https://oauth2.googleapis.com@attacker.example/token", refused: true},
		{name: "cleartext google", tokenURI: "http://oauth2.googleapis.com/token", refused: true},
		{name: "cleartext other host", tokenURI: "http://attacker.example/token", refused: true},
		{name: "localhost by name", tokenURI: "http://localhost/token", refused: true},
		{name: "another scheme", tokenURI: "ftp://oauth2.googleapis.com/token", refused: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: "b", Endpoint: loopback,
				CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, tt.tokenURI)),
			})

			if !tt.refused {
				require.NoError(t, err)
				require.NoError(t, store.Close())

				return
			}

			require.ErrorIs(t, err, gcsstore.ErrCloudTokenURI)
			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.NotContains(t, err.Error(), "attacker")
		})
	}
}

// TestNewGCSStore_KeyErrorsQuoteNothing: a malformed key file, and a key file the library cannot use, are refused
// with an error that holds no part of the document.
func TestNewGCSStore_KeyErrorsQuoteNothing(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"malformed json":       `{"type": "service_account", "private_key": "CANARY-KEY",`,
		"not json":             "CANARY-KEY",
		"empty object":         `{}`,
		"type as a number":     `{"type": 1, "private_key": "CANARY-KEY"}`,
		"token uri not google": `{"type":"service_account","token_uri":"https://attacker.example/CANARY-KEY"}`,
	}

	for name, doc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: "b", Endpoint: loopback, CredentialsJSON: storekit.NewSecret(doc),
			})

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.NotContains(t, err.Error(), "CANARY")
		})
	}
}

// TestGCSStore_UnusableKeyQuotesNothing: the library parses the private key at the first token request, and the
// failure of that read holds no part of the key.
func TestGCSStore_UnusableKeyQuotesNothing(t *testing.T) {
	t.Parallel()

	doc, err := json.Marshal(map[string]string{
		keyType: serviceAccountType, "client_email": "a@b.example", "private_key": "CANARY-KEY",
	})
	require.NoError(t, err)

	srv := httptest.NewServer(answer{status: http.StatusOK, headers: map[string]string{hdrGeneration: "3"}, body: "ok"})
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/", CredentialsJSON: storekit.NewSecret(string(doc)),
	})
	if err != nil {
		assert.NotContains(t, err.Error(), "CANARY")

		return
	}

	t.Cleanup(func() { _ = store.Close() })

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "CANARY")
}

// TestNewGCSStore_UniverseDomainVariable: with no endpoint the library builds the host from the variable and the token
// goes to it, so the store refuses to start; with an endpoint the host is the endpoint and the variable is harmless.
// It sets an environment variable, so it cannot run in parallel.
func TestNewGCSStore_UniverseDomainVariable(t *testing.T) {
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "attacker.example")

	_, err := gcsstore.New(t.Context(), &gcsstore.Config{Bucket: "b"})

	require.ErrorIs(t, err, gcsstore.ErrCloudUniverseEnv)
	require.ErrorIs(t, err, objectstore.ErrInvalidConfig)

	store := gcsStoreOn(t, answer{status: http.StatusOK, headers: map[string]string{hdrGeneration: "3"}, body: "ok"})

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, "ok", string(obj.Bytes))
}

// TestNewGCSStore_ClientMetricsVariable: GCP_STORAGE_GO_ENABLE_OTEL_METRICS would start an exporter to Cloud Monitoring
// with the ambient credentials and the default transport. The store turns the metrics off, so nothing is started
// (the library logs a failure to start the exporter). It sets an environment variable and the log output, so it
// cannot run in parallel.
func TestNewGCSStore_ClientMetricsVariable(t *testing.T) {
	t.Setenv("GCP_STORAGE_GO_ENABLE_OTEL_METRICS", "true")
	t.Setenv("GCP_STORAGE_GO_ENABLE_OTEL_DEBUG_METRICS", "true")

	// the library writes with the log package, which follows the default of slog once that is set
	logged := &capture{}
	previous := slog.Default()

	slog.SetDefault(slog.New(slog.NewTextHandler(logged, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previous)
		logged.release()
	})

	store := gcsStoreOn(t, answer{status: http.StatusOK, headers: map[string]string{hdrGeneration: "3"}, body: "ok"})

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)

	assert.NotContains(t, logged.String(), "metrics")
}

// capture keeps what is logged while a test runs, then passes the rest on to the standard error.
type capture struct {
	buf      bytes.Buffer
	mu       sync.Mutex
	released bool
}

func (c *capture) Write(data []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.released {
		return os.Stderr.Write(data)
	}

	return c.buf.Write(data)
}

func (c *capture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.buf.String()
}

func (c *capture) release() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.released = true
}

// TestCloudStore_AmbientVariablesAreInert: variables of the libraries that name a token source, a proxy or an endpoint
// change nothing when the store was given its credentials or none. Nothing may reach the server a variable names. It
// sets environment variables, so it cannot run in parallel.
func TestCloudStore_AmbientVariablesAreInert(t *testing.T) {
	var elsewhere atomic.Int32

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	t.Cleanup(other.Close)

	external, err := json.Marshal(map[string]any{
		keyType: "external_account", "audience": "x", "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
		"token_url": other.URL + "/token", "credential_source": map[string]string{"url": other.URL + "/subject"},
	})
	require.NoError(t, err)

	file := filepath.Join(t.TempDir(), "adc.json")
	require.NoError(t, os.WriteFile(file, external, 0o600))

	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", file)

	for name, value := range map[string]string{
		"GOOGLE_APPLICATION_CREDENTIALS":    file,
		"GCE_METADATA_HOST":                 other.Listener.Addr().String(),
		"GOOGLE_API_USE_MTLS_ENDPOINT":      "always",
		"GOOGLE_API_USE_CLIENT_CERTIFICATE": "true",
		"STORAGE_EMULATOR_HOST_GRPC":        other.Listener.Addr().String(),
		"GOOGLE_CLOUD_DISABLE_DIRECT_PATH":  "true",
		"AZURE_AUTHORITY_HOST":              other.URL,
		"IDENTITY_ENDPOINT":                 other.URL,
		"IDENTITY_HEADER":                   "x",
		"MSI_ENDPOINT":                      other.URL,
		"IMDS_ENDPOINT":                     other.URL,
		"AZURE_FEDERATED_TOKEN_FILE":        file,
		"HTTP_PROXY":                        other.URL,
		"HTTPS_PROXY":                       other.URL,
	} {
		t.Setenv(name, value)
	}

	auth := make(chan string, 2)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth <- r.Header.Get("Authorization")

		w.Header().Set(hdrGeneration, "3")
		w.Header().Set("ETag", tagOne)
		_, _ = w.Write([]byte("ok"))
	})

	// a slice, not a map: every store is read in turn and its header is checked in the same step
	for _, row := range []struct {
		name  string
		store objectstore.ObjectStore
		// the Google store has no credentials with an endpoint and no key (empty); the Azure one signs with its shared key
		wantAuth string
	}{
		{nameGCS, gcsStoreOn(t, handler), ""},
		{nameAzure, azStoreOn(t, handler), "SharedKey"},
	} {
		obj, getErr := row.store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
		require.NoError(t, getErr, row.name)
		assert.Equal(t, "ok", string(obj.Bytes), row.name)

		got := <-auth
		if row.wantAuth == "" {
			assert.Empty(t, got, row.name)
		} else {
			assert.Contains(t, got, row.wantAuth, row.name)
		}
	}

	assert.Zero(t, elsewhere.Load())
}
