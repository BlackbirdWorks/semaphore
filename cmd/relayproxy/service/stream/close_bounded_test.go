package stream_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

var errReleased = errors.New("released by the test")

// deafConn is a client that never reads and whose connection ignores its close: the write returns only when the test
// releases it, and a close can be made to block too.
type deafConn struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	// blockClose makes Close wait for the release too.
	blockClose bool
}

func newDeafConn(blockClose bool) *deafConn {
	return &deafConn{entered: make(chan struct{}), release: make(chan struct{}), blockClose: blockClose}
}

func (c *deafConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.once.Do(func() { close(c.entered) })

	<-c.release

	return errReleased
}

func (c *deafConn) Close() error {
	if c.blockClose {
		<-c.release
	}

	return nil
}

// A client that never reads and a connection that never closes do not hold Close past its context: it returns at the
// deadline and says how many goroutines it left, and a later Close finds nothing running.
func TestWebsocketClose_IsBoundedByItsContext(t *testing.T) {
	t.Parallel()

	const deadline = 2 * time.Second

	tests := []struct {
		name       string
		blockClose bool
	}{
		{name: "a write that ignores the close"},
		{name: "a close that does not return", blockClose: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewWebsocketService(stream.WithWebsocketWriters(1))
				conn := newDeafConn(tt.blockClose)

				svc.Register(conn, setA)
				svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
				<-conn.entered

				ctx, cancel := context.WithTimeout(t.Context(), deadline)
				defer cancel()

				began := time.Now()
				err := svc.Close(ctx)

				require.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Contains(t, err.Error(), "goroutine(s) still running")
				assert.Equal(t, deadline, time.Since(began), "Close returns at the deadline")
				require.Error(t, svc.WaitForCleanup(endedContext()), "the service did not finish closing")

				// the client lets go: what the first Close left ends, and a Close with room finishes the job
				close(conn.release)
				synctest.Wait()

				require.NoError(t, svc.Close(t.Context()))
				require.NoError(t, svc.WaitForCleanup(t.Context()))
			})
		})
	}
}

// A subscribe callback that does not return does not hold the close of the SSE service past its context.
func TestSSEClose_IsBoundedByItsContext(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		svc := stream.NewSSEService()
		hold := make(chan struct{})
		entered := make(chan struct{})

		svc.SetOnSubscribe(func(string) {
			close(entered)
			<-hold
		})

		reqCtx, endRequest := context.WithCancel(t.Context())
		req := httptest.NewRequestWithContext(reqCtx, http.MethodGet, "/?stream="+setA, http.NoBody)

		var served sync.WaitGroup

		served.Go(func() { svc.ServeHTTP(httptest.NewRecorder(), req) })

		<-entered

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		began := time.Now()
		err := svc.Close(ctx)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Contains(t, err.Error(), "goroutine(s) still running")
		assert.Equal(t, time.Second, time.Since(began), "Close returns at the deadline")

		close(hold)
		endRequest()
		served.Wait()
		synctest.Wait()

		require.NoError(t, svc.Close(t.Context()))
	})
}
