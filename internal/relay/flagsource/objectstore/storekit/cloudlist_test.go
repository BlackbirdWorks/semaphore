package storekit_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// listPrefix is the prefix the tests list below.
const listPrefix = "sets/"

const gcsListOK = `{"items":[{"name":"sets/a.yaml","generation":"3","size":"2","updated":"2026-01-02T03:04:05Z"}]}`

func gcsList(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	//nolint:errcheck // best-effort write in test handler or fake
	_, _ = w.Write([]byte(gcsListOK))
}

// gcsListerOn builds the Google store on the handler, with the service account key file the test plants (empty: none).
func gcsListerOn(t *testing.T, handler http.Handler, keyFile string) *gcsstore.Store {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	cfg := &gcsstore.Config{Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/"}
	if keyFile != "" {
		cfg.CredentialsJSON = storekit.NewSecret(keyFile)
	}

	store, err := gcsstore.New(t.Context(), cfg)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store
}

// A listing never follows a redirect to another host: the library puts its credential on every request it sends.
func TestCloudStore_ListRedirectToAnotherHostIsRefused(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32

	other := siblingHost(t, &hits)
	store := gcsListerOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
	}), "")

	_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})

	require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
	assert.Zero(t, hits.Load(), "the other host saw a request")
	assert.NotContains(t, err.Error(), "127.0.0.1")
}

// The variables of the libraries that name a token source, a proxy or an endpoint change nothing for a listing: with
// only an emulator endpoint configured no request goes to a metadata server or any other host. It sets environment
// variables, so it cannot run in parallel.
func TestCloudStore_ListAmbientVariablesAreInert(t *testing.T) {
	var elsewhere atomic.Int32

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	t.Cleanup(other.Close)

	t.Setenv("GCE_METADATA_HOST", other.Listener.Addr().String())
	t.Setenv("HTTP_PROXY", other.URL)
	t.Setenv("HTTPS_PROXY", other.URL)

	auth := make(chan string, 1)
	store := gcsListerOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth <- r.Header.Get("Authorization")

		gcsList(w, r)
	}), "")

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)

	assert.Empty(t, <-auth, "no credentials with an emulator endpoint and no key file")
	assert.Zero(t, elsewhere.Load())
}

// Plants of the redaction test: a service account key file with a distinctive token.

func plantedServiceAccount(t *testing.T, tokenURL string) (string, string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	doc, err := json.Marshal(map[string]string{
		"type": "service_account", "project_id": "p", "private_key_id": "k", "client_email": "sa@p.example",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), "token_uri": tokenURL,
	}, jsonkit.Wire())
	require.NoError(t, err)

	return string(doc), base64.StdEncoding.EncodeToString(der)
}

// A failed listing says nothing of the credentials: the answer of the service is made to echo every header the request
// had, and neither the service account key file nor the token it got shows in the error or its printed forms.
func TestCloudStore_ListFailureNeverShowsACredential(t *testing.T) {
	t.Parallel()

	token := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, plantedToken())
	}))
	t.Cleanup(token.Close)

	keyFile, privateBody := plantedServiceAccount(t, token.URL+"/token")

	var signed atomic.Bool

	store := gcsListerOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signed.Store(strings.Contains(r.Header.Get("Authorization"), plantedToken()))

		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusForbidden)

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = fmt.Fprintf(w, "%s %v", r.URL.String(), r.Header)
	}), keyFile)

	_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.Error(t, err)
	assert.True(t, signed.Load(), "the request carried the token the test looks for")

	for _, out := range []string{err.Error(), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
		for _, secret := range []string{plantedToken(), privateBody, "PRIVATE KEY", "Bearer "} {
			assert.NotContains(t, out, secret)
		}
	}
}

func plantedToken() string {
	return testsecret.Decode("UExBTlRFRC1BQ0NFU1MtVE9LRU4tOTg3NjU0MzIxMA==")
}
