package mongodbretriever_test

import (
	"context"
	"log/slog"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
)

func TestMongoDBRetriever_ShutdownWithoutInit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		r          *mongodbretriever.Retriever
		wantStatus retriever.Status
	}{
		{
			name:       "a retriever that was never initialized",
			r:          &mongodbretriever.Retriever{},
			wantStatus: retriever.RetrieverNotReady,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.r.URI != "" {
				require.NoError(t, tt.r.Init(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), nil))
				require.Equal(t, retriever.RetrieverReady, tt.r.Status())
			}

			require.NoError(t, tt.r.Shutdown(t.Context()))
			assert.Equal(t, tt.wantStatus, tt.r.Status())
			// a second Shutdown is harmless
			require.NoError(t, tt.r.Shutdown(t.Context()))
			assert.Equal(t, tt.wantStatus, tt.r.Status())
		})
	}
}

// silentServer listens on a local port, accepts every connection and never answers it. The accepted connections
// come on the channel; the test closes them when it releases the client.
func silentServer(t *testing.T) (string, chan net.Conn) {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	accepted := make(chan net.Conn, 64)
	stop, exited := make(chan struct{}), make(chan struct{})

	go func() {
		defer close(exited)

		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			select {
			case accepted <- conn:
			case <-stop:
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = conn.Close()

				return
			}
		}
	}()

	t.Cleanup(func() {
		// the loop ends first, then what it accepted is closed: no connection is left behind
		close(stop)

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		<-exited

		for {
			select {
			case conn := <-accepted:
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = conn.Close()
			default:
				return
			}
		}
	})

	return listener.Addr().String(), accepted
}

// Shutdown waits for the disconnection without holding the lock. A load balanced client has no monitor, so the
// retrieve goes straight to a connection attempt against a server that accepts and never answers. With a connect
// timeout of zero the driver does not cancel that attempt when the pool closes, so the disconnection waits until the
// server lets go of the connection. While it waits, Status must answer; then the test releases the server.
func TestMongoDBRetriever_Shutdown_DoesNotHoldStatus(t *testing.T) {
	t.Parallel()

	addr, accepted := silentServer(t)

	r := &mongodbretriever.Retriever{
		URI: "mongodb://" + addr +
			"/?loadBalanced=true&connectTimeoutMS=0&serverSelectionTimeoutMS=60000",
		Database:   "db",
		Collection: "flags",
	}

	require.NoError(t, r.Init(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), nil))

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// the retrieve holds a connection attempt open, so that the disconnection has something to wait for
	retrieving := make(chan struct{})

	go func() {
		defer close(retrieving)

		//nolint:errcheck // test checks concurrency or faults; return error not under test
		_, _ = r.Retrieve(ctx)
	}()

	// the server has seen the connection and does not answer it
	select {
	case conn := <-accepted:
		accepted <- conn
	case <-ctx.Done():
		require.FailNow(t, "the client did not connect")
	}

	shutdown := make(chan struct{})

	go func() {
		defer close(shutdown)

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = r.Shutdown(ctx)
	}()

	// Status turns to not ready as soon as Shutdown dropped the connection, whatever the disconnection does
	status := make(chan struct{})

	go func() {
		defer close(status)

		for r.Status() != retriever.RetrieverNotReady {
			runtime.Gosched()
		}
	}()

	select {
	case <-status:
	case <-ctx.Done():
		require.Fail(t, "Status waits for the disconnection")
	}

	select {
	case <-shutdown:
		require.Fail(t, "the disconnection ended before it was released")
	default:
	}

	// release the server: the connection attempt fails and the disconnection ends
	select {
	case conn := <-accepted:
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = conn.Close()
	case <-ctx.Done():
		require.Fail(t, "the connection is gone")
	}

	<-shutdown
	cancel()
	<-retrieving
}
