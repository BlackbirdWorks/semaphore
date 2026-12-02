package storekit_test

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

// lister is a cloud store as a flag source uses it: the listing, and the request that describes one object.
type lister struct {
	objectstore.Lister
	// answer is the answer of a listing that succeeds.
	answer http.HandlerFunc
	// wantAuth is what the Authorization header of a request holds, empty for none.
	wantAuth string
	name     string
}

const (
	gcsListOK = `{"items":[{"name":"sets/a.yaml","generation":"3","size":"2","updated":"2026-01-02T03:04:05Z"}]}`
	azListOK  = `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="control"><Blobs><Blob>` +
		`<Name>sets/a.yaml</Name><Properties><Last-Modified>Fri, 02 Jan 2026 03:04:05 GMT</Last-Modified>` +
		`<Etag>0x8D</Etag><Content-Length>2</Content-Length></Properties></Blob></Blobs><NextMarker></NextMarker>` +
		`</EnumerationResults>`
)

func gcsList(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
}

func azList(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(body))
	}
}

// listerOn builds the store of the kind on the handler, with the key or the key file the test plants.
func listerOn(t *testing.T, kind string, handler http.Handler, gcsKey, azureKey string) *lister {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	if kind == nameGCS {
		cfg := &gcsstore.Config{Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/"}
		if gcsKey != "" {
			cfg.CredentialsJSON = storekit.NewSecret(gcsKey)
		}

		store, err := gcsstore.New(t.Context(), cfg)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })

		return &lister{name: kind, Lister: store, answer: gcsList(gcsListOK)}
	}

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: storekit.NewSecret(azureKey),
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return &lister{name: kind, Lister: store, answer: azList(azListOK), wantAuth: "SharedKey"}
}

var kinds = []string{nameGCS, nameAzure}

// A listing never follows a redirect to another host: the library puts its credential on every request it sends.
func TestCloudStore_ListRedirectToAnotherHostIsRefused(t *testing.T) {
	t.Parallel()

	for _, kind := range kinds {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			var hits atomic.Int32

			other := siblingHost(t, &hits)
			store := listerOn(t, kind, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
			}), "", azKey())

			_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "sets/"})

			require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
			assert.Zero(t, hits.Load(), "the other host saw a request")
			assert.NotContains(t, err.Error(), "127.0.0.1")
		})
	}
}

// The variables of the libraries that name a token source, a proxy or an endpoint change nothing for a listing: with
// only an emulator endpoint configured no request goes to a metadata server or any other host. It sets environment
// variables, so it cannot run in parallel.
func TestCloudStore_ListAmbientVariablesAreInert(t *testing.T) {
	var elsewhere atomic.Int32

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	t.Cleanup(other.Close)

	for name, value := range map[string]string{
		"GCE_METADATA_HOST":    other.Listener.Addr().String(),
		"IDENTITY_ENDPOINT":    other.URL,
		"IDENTITY_HEADER":      "x",
		"MSI_ENDPOINT":         other.URL,
		"IMDS_ENDPOINT":        other.URL,
		"AZURE_AUTHORITY_HOST": other.URL,
		"HTTP_PROXY":           other.URL,
		"HTTPS_PROXY":          other.URL,
	} {
		t.Setenv(name, value)
	}

	for _, kind := range kinds {
		auth := make(chan string, 1)
		store := listerOn(t, kind, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth <- r.Header.Get("Authorization")

			if kind == nameGCS {
				gcsList(gcsListOK)(w, r)

				return
			}

			azList(azListOK)(w, r)
		}), "", azKey())

		page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "sets/"})
		require.NoError(t, err, kind)
		require.Len(t, page.Entries, 1, kind)

		got := <-auth
		if store.wantAuth == "" {
			assert.Empty(t, got, kind)
		} else {
			assert.Contains(t, got, store.wantAuth, kind)
		}
	}

	assert.Zero(t, elsewhere.Load())
}

// Plants of the redaction test: a distinctive account key, and a service account key file with a distinctive token.
const (
	plantedAccountKey = "PLANTED-ACCOUNT-KEY-0123456789"
	plantedToken      = "PLANTED-ACCESS-TOKEN-9876543210"
)

func plantedServiceAccount(t *testing.T, tokenURL string) (file, privateKey string) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	privateKey = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))

	doc, err := json.Marshal(map[string]string{
		"type": "service_account", "project_id": "p", "private_key_id": "k", "client_email": "sa@p.example",
		"private_key": privateKey, "token_uri": tokenURL,
	})
	require.NoError(t, err)

	return string(doc), base64.StdEncoding.EncodeToString(der)
}

// A failed listing and a failed properties request say nothing of the credentials: the answer of the service is made
// to echo every header the request had, and neither the account key, nor the service account key file, nor the token
// it got shows in the error, in its printed forms, or in the text of the failure.
func TestCloudStore_ListFailureNeverShowsACredential(t *testing.T) {
	t.Parallel()

	for _, kind := range kinds {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			token := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"token_type":"Bearer","expires_in":3600}`, plantedToken)
			}))
			t.Cleanup(token.Close)

			keyFile, privateBody := plantedServiceAccount(t, token.URL+"/token")
			var signed atomic.Bool

			echo := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auth := r.Header.Get("Authorization")
				signed.Store(strings.Contains(auth, plantedToken) || strings.HasPrefix(auth, "SharedKey"))

				w.Header().Set("Content-Type", "text/plain")
				w.WriteHeader(http.StatusForbidden)

				_, _ = fmt.Fprintf(w, "%s %v", r.URL.String(), r.Header)
			})

			store := listerOn(t, kind, echo, keyFile, base64.StdEncoding.EncodeToString([]byte(plantedAccountKey)))

			_, listErr := store.List(t.Context(), objectstore.ListRequest{Prefix: "sets/"})
			require.Error(t, listErr)

			_, headErr := store.Head(t.Context(), "sets/a.yaml")
			if kind == nameAzure {
				require.Error(t, headErr)
			}

			assert.True(t, signed.Load(), "the request carried the credential the test looks for")

			for _, err := range []error{listErr, headErr} {
				if err == nil {
					continue
				}

				for _, out := range []string{err.Error(), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
					for _, secret := range []string{
						plantedToken, plantedAccountKey, base64.StdEncoding.EncodeToString([]byte(plantedAccountKey)),
						privateBody, "PRIVATE KEY", "Bearer ",
					} {
						assert.NotContains(t, out, secret)
					}
				}
			}
		})
	}
}

// An endpoint that carries a shared access signature (a query) is refused, and the refusal does not repeat it.
func TestCloudStore_EndpointWithASASTokenIsRefused(t *testing.T) {
	t.Parallel()

	const sas = "sv=2022&sig=PLANTED-SAS-SIGNATURE"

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
