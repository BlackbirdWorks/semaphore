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

// Shutdown waits for the disconnection without holding the lock: a server that accepts and never answers keeps the
// disconnection waiting, and meanwhile Status answers. The disconnection can end at once on a loaded machine, so this
// guards a Status that hangs for good, not the time it waits.
func TestMongoDBRetriever_Shutdown_DoesNotHoldStatus(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	accepted := make(chan net.Conn, 64)

	t.Cleanup(func() {
		_ = listener.Close()

		for {
			select {
			case conn := <-accepted:
				_ = conn.Close()
			default:
				return
			}
		}
	})

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			accepted <- conn
		}
	}()

	r := &mongodbretriever.Retriever{
		URI:        "mongodb://" + listener.Addr().String() + "/?connectTimeoutMS=1000&serverSelectionTimeoutMS=5000",
		Database:   "db",
		Collection: "flags",
	}

	require.NoError(t, r.Init(logctx.With(t.Context(), slog.New(slog.DiscardHandler)), nil))

	// the retrieve holds an operation in flight, so that the disconnection has something to wait for
	opCtx, stopOp := context.WithCancel(t.Context())
	defer stopOp()

	retrieving := make(chan struct{})

	go func() {
		defer close(retrieving)

		_, _ = r.Retrieve(opCtx)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// the server holds a connection that it never answers: the disconnection has something to wait for
	select {
	case conn := <-accepted:
		accepted <- conn
	case <-ctx.Done():
		require.FailNow(t, "the client did not connect")
	}

	shutdown := make(chan struct{})

	go func() {
		_ = r.Shutdown(ctx)

		close(shutdown)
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

	<-shutdown
	stopOp()
	<-retrieving
}
