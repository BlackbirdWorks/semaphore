package gcsstore_test

import (
	"bytes"
	"compress/gzip"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

// closeFailureBound is how long a failing run waits for a connection that Close left open; a passing run does not wait.
const closeFailureBound = 30 * time.Second

// siblingHost is the address of a server under another host name than 127.0.0.1: the redirect policy compares hosts.
func siblingHost(t *testing.T, hits *atomic.Int32) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set(hdrGeneration, "9")
		w.Header().Set("ETag", tagOne)
		_, _ = w.Write([]byte("elsewhere"))
	}))
	t.Cleanup(srv.Close)

	return strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
}

// TestGCSStore_RedirectDoesNotCarryTheToken: the token of a service account does not reach another host.
func TestGCSStore_RedirectDoesNotCarryTheToken(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32

	other := siblingHost(t, &hits)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/token") {
			_, _ = w.Write([]byte(`{"access_token":"the-token","token_type":"Bearer","expires_in":3600}`))

			return
		}

		http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})

	require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
	assert.Zero(t, hits.Load(), "the other host saw a request")
}

// TestGCSStore_GzipObject: an object stored compressed is decoded on the way, the size limit counts the decoded bytes
// and a bomb is cut at the limit.
func TestGCSStore_GzipObject(t *testing.T) {
	t.Parallel()

	compress := func(content string) []byte {
		var buf bytes.Buffer

		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write([]byte(content))
		require.NoError(t, zw.Close())

		return buf.Bytes()
	}

	serve := func(content []byte) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set(hdrGeneration, "4")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
			_, _ = w.Write(content)
		})
	}

	plain := strings.Repeat("flag set ", 100)

	t.Run("plain bytes", func(t *testing.T) {
		t.Parallel()

		obj, err := gcsStoreOn(
			t,
			serve(compress(plain)),
		).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10000})

		require.NoError(t, err)
		assert.Equal(t, plain, string(obj.Bytes))
	})

	t.Run("a bomb is too large", func(t *testing.T) {
		t.Parallel()

		bomb := compress(strings.Repeat("0", 10<<20))
		require.Less(t, len(bomb), 64<<10, "the stored object is small")

		_, err := gcsStoreOn(t, serve(bomb)).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 1 << 20})

		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	})
}

// TestGCSStore_CloseClosesTheConnections: no connection stays open after Close.
func TestGCSStore_CloseClosesTheConnections(t *testing.T) {
	t.Parallel()

	closed := make(chan struct{}, 8)

	srv := httptest.NewUnstartedServer(
		storetest.Answer{Status: http.StatusOK, Headers: map[string]string{hdrGeneration: "3"}, Body: "x"},
	)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/",
	})
	require.NoError(t, err)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	require.NoError(t, store.Close())

	select {
	case <-closed:
	// the timer is only the bound of a failure: t.Context() is cancelled after the test body returns, so a Close that
	// leaves the connection open would otherwise block here until the package timeout. A passing run never waits on it.
	case <-time.After(closeFailureBound):
		require.FailNow(t, "the connection stayed open")
	}
}

// TestNewGCSStore_OnlyAServiceAccountKey: a key file of another kind (a workload identity configuration reads a URL or
// a file of its own) is refused, and the refusal does not quote it.
func TestNewGCSStore_OnlyAServiceAccountKey(t *testing.T) {
	t.Parallel()

	kinds := map[string]string{
		"authorized user": `{"type":"authorized_user","client_id":"CANARY","client_secret":"CANARY",` +
			`"refresh_token":"CANARY"}`,
		"external account": `{"type":"external_account","audience":"CANARY","subject_token_type":"x",` +
			`"token_url":"http://127.0.0.1:1/t","credential_source":{"file":"/etc/passwd"}}`,
	}

	for name, doc := range kinds {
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
