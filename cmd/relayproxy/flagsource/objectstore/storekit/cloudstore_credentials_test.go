package storekit_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

const (
	serviceAccountType = "service_account"
	keyType            = "type"
)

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
		{nameGCS, gcsStoreOnPrefix("")(t, handler), ""},
		{nameAzure, azStoreOnPrefix("")(t, handler), "SharedKey"},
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
