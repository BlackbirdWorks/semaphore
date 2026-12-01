package storekit_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

// connectionServer starts a server whose closed connections are announced on the returned channel.
func connectionServer(t *testing.T, handler http.Handler) (*httptest.Server, <-chan struct{}) {
	t.Helper()

	closed := make(chan struct{}, 8)

	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	return srv, closed
}

// requireStillOpen fails when the server already saw a connection close.
func requireStillOpen(t *testing.T, closed <-chan struct{}) {
	t.Helper()

	select {
	case <-closed:
		require.FailNow(t, "the connection was closed before the store was asked to release it")
	default:
	}
}

// requireClosed waits for the server to see a connection close. The timer is only the bound of a failure: a store
// that does not release its pool would otherwise block here until the package timeout.
func requireClosed(t *testing.T, closed <-chan struct{}) {
	t.Helper()

	select {
	case <-closed:
	case <-time.After(closeFailureBound):
		require.FailNow(t, "the idle connection stayed open")
	}
}

// TestHTTPStore_CloseIdleConnections: the real method of the store runs (it is not the no-op of NoLifecycle), so the
// server sees the idle connection of the pool close.
func TestHTTPStore_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	srv, closed := connectionServer(t, answer{status: http.StatusOK, body: "x"})

	store, err := httpstore.New(&httpstore.Config{BaseURL: srv.URL + "/", MaxRedirects: -1})
	require.NoError(t, err)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, "x", string(obj.Bytes))

	requireStillOpen(t, closed)

	store.CloseIdleConnections()

	requireClosed(t, closed)
}

// TestAzureBlobStore_CloseIdleConnections: the same for the Azure store, over the emulation of the blob service. (The
// Close of the Google Cloud Storage store has its own: TestGCSStore_CloseClosesTheConnections.)
func TestAzureBlobStore_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	backend := cloudfake.NewAzure("")
	srv, closed := connectionServer(t, backend)

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: storekit.NewSecret(azKey()),
	})
	require.NoError(t, err)

	require.NoError(t, backend.Put(keyYAML, []byte(bodyABC)))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, bodyABC, string(obj.Bytes))

	requireStillOpen(t, closed)

	store.CloseIdleConnections()

	requireClosed(t, closed)
}
