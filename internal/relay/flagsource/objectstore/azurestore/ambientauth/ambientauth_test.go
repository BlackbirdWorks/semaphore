// Package ambientauth_test holds the one test that needs the trust store of the process: the Azure store with ambient
// credentials sends them over https only, so the test server has to be trusted, and the standard library reads
// SSL_CERT_FILE once per process. The test lives in a package of its own so that no other test reads the trust store
// first.
package ambientauth_test

import (
	"crypto/rand"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// challenge is what a hostile or compromised store answers to an authenticated request: the library of Azure would
// ask the credential for a token for the resource it names and send the request again with it.
const challenge = `Bearer authorization_uri="https://login.microsoftonline.com/other-tenant/oauth2/authorize" ` +
	`resource_id="https://vault.example"`

// farFuture is the epoch second of the expiry of the test token (year 2100): no clock is read.
const farFuture = "4102444800"

// TestAzureBlobStore_AnswerCannotSteerTheToken: a 401 with WWW-Authenticate must not make the store fetch a token for
// another resource or send a second request. One request, one token for the storage resource, a denied read.
func TestAzureBlobStore_AnswerCannotSteerTheToken(t *testing.T) {
	var (
		mu        sync.Mutex
		resources []string
		hits      int
	)

	identity := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()

		resources = append(resources, r.URL.Query().Get("resource"))
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write(
			[]byte(
				`{"access_token":"` + testsecret.Decode(
					"dGhlLXRva2Vu",
				) + `","expires_on":"` + farFuture + `","token_type":"Bearer"}`,
			),
		)
	}))
	t.Cleanup(identity.Close)

	blobs := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()

		w.Header().Set("WWW-Authenticate", challenge)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(blobs.Close)

	trusted := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(trusted, pem.EncodeToMemory(
		&pem.Block{Type: "CERTIFICATE", Bytes: blobs.Certificate().Raw}), 0o600))

	for _, name := range []string{
		"AZURE_TENANT_ID", "AZURE_CLIENT_SECRET", "AZURE_FEDERATED_TOKEN_FILE", "MSI_ENDPOINT",
		"AZURE_TOKEN_CREDENTIALS", "AZURE_CLIENT_CERTIFICATE_PATH", "AZURE_USERNAME",
	} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}

	t.Setenv("SSL_CERT_FILE", trusted)
	t.Setenv("SSL_CERT_DIR", t.TempDir())
	t.Setenv("IDENTITY_ENDPOINT", identity.URL+"/msi/token")
	t.Setenv("IDENTITY_HEADER", "secret")
	// a client id of its own: the credential caches its tokens by client id, across runs of the test in one process
	t.Setenv("AZURE_CLIENT_ID", "client-"+rand.Text())

	store, err := azurestore.New(&azurestore.Config{
		AccountName: "acct", Container: "c", Endpoint: blobs.URL + "/acct",
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "m.yaml", Limit: 10})

	require.ErrorIs(t, err, storekit.ErrCloudAuth)

	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, 1, hits, "one request: the answer must not make the library send it again")
	assert.Equal(t, []string{"https://storage.azure.com"}, resources)
}
