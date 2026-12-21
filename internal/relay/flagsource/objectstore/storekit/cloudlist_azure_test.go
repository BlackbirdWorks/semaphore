package storekit_test

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const azListOK = `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="control"><Blobs><Blob>` +
	`<Name>sets/a.yaml</Name><Properties><Last-Modified>Fri, 02 Jan 2026 03:04:05 GMT</Last-Modified>` +
	`<Etag>0x8D</Etag><Content-Length>2</Content-Length></Properties></Blob></Blobs><NextMarker></NextMarker>` +
	`</EnumerationResults>`

const plantedAccountKey = "PLANTED-ACCOUNT-KEY-0123456789"

func azList(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/xml")
	//nolint:errcheck // best-effort write in test handler or fake
	_, _ = w.Write([]byte(azListOK))
}

// azListerOn builds the Azure store on the handler, with the account key the test plants (base64).
func azListerOn(t *testing.T, handler http.Handler, accountKey string) *azurestore.Store {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: storekit.NewSecret(accountKey),
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return store
}

// A listing and a properties request never follow a redirect to another host: the library puts its credential on
// every request it sends.
func TestCloudStore_AzureRedirectToAnotherHostIsRefused(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32

	other := siblingHost(t, &hits)
	store := azListerOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
	}), azKey())

	_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)

	_, err = store.Head(t.Context(), listPrefix+"a.yaml")
	require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)

	assert.Zero(t, hits.Load(), "the other host saw a request")
	assert.NotContains(t, err.Error(), "127.0.0.1")
}

// The variables of the libraries that name a token source, a proxy or an endpoint change nothing: with an endpoint and
// an account key configured no request goes to the instance metadata service or any other host, and the request is
// signed with the key. It sets environment variables, so it cannot run in parallel.
func TestCloudStore_AzureAmbientVariablesAreInert(t *testing.T) {
	var elsewhere atomic.Int32

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	t.Cleanup(other.Close)

	t.Setenv("IDENTITY_ENDPOINT", other.URL)
	t.Setenv("IDENTITY_HEADER", "x")
	t.Setenv("MSI_ENDPOINT", other.URL)
	t.Setenv("IMDS_ENDPOINT", other.URL)
	t.Setenv("AZURE_AUTHORITY_HOST", other.URL)
	t.Setenv("AZURE_CLIENT_ID", "client")
	t.Setenv("AZURE_TENANT_ID", "tenant")
	t.Setenv("HTTP_PROXY", other.URL)
	t.Setenv("HTTPS_PROXY", other.URL)

	auth := make(chan string, 2)
	store := azListerOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth <- r.Header.Get("Authorization")

		azList(w, r)
	}), azKey())

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)

	assert.True(t, strings.HasPrefix(<-auth, "SharedKey "), "the request is signed with the account key")
	assert.Zero(t, elsewhere.Load())
}

// With an endpoint and no account key the store uses the default Azure credential chain, and the library refuses to
// send a token over plain http: a loopback endpoint with no key is refused and not one request reaches the server.
func TestCloudStore_AzureEndpointWithoutKeyOverHTTPSendsNothing(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		azList(w, r)
	}))
	t.Cleanup(srv.Close)

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	_, listErr := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.Error(t, listErr)

	_, headErr := store.Head(t.Context(), listPrefix+"a.yaml")
	require.Error(t, headErr)

	assert.Zero(t, hits.Load(), "a request reached the server")
}

// A failed listing and a failed properties request say nothing of the credentials: the answer of the service is made to
// echo every header the request had, and the account key shows neither in the errors nor in their printed forms.
func TestCloudStore_AzureFailureNeverShowsACredential(t *testing.T) {
	t.Parallel()

	encoded := base64.StdEncoding.EncodeToString([]byte(plantedAccountKey))

	var signed atomic.Bool

	store := azListerOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signed.Store(strings.HasPrefix(r.Header.Get("Authorization"), "SharedKey"))

		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusForbidden)

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = fmt.Fprintf(w, "%s %v", r.URL.String(), r.Header)
	}), encoded)

	_, listErr := store.List(t.Context(), objectstore.ListRequest{Prefix: listPrefix})
	require.Error(t, listErr)

	_, headErr := store.Head(t.Context(), listPrefix+"a.yaml")
	require.Error(t, headErr)

	assert.True(t, signed.Load(), "the request carried the credential the test looks for")

	for _, err := range []error{listErr, headErr} {
		for _, out := range []string{err.Error(), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
			for _, secret := range []string{plantedAccountKey, encoded, "SharedKey"} {
				assert.NotContains(t, out, secret)
			}
		}
	}
}

// An endpoint that carries a shared access signature (a query) is refused, and the refusal does not repeat it.
func TestCloudStore_EndpointWithASASTokenIsRefused(t *testing.T) {
	t.Parallel()

	sas := "sv=2022&sig=" + testsecret.Decode("UExBTlRFRC1TQVMtU0lHTkFUVVJF")

	err := storekit.ValidCloudEndpoint("https://acct.blob.core.windows.net/?" + sas)
	require.Error(t, err)
	assert.NotContains(t, strings.ToLower(err.Error()), "planted")

	_, err = azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: "https://acct.blob.core.windows.net/?" + sas,
		AccountKey: storekit.NewSecret(azKey()),
	})
	require.Error(t, err)
	assert.NotContains(t, strings.ToLower(err.Error()), "planted")
}
