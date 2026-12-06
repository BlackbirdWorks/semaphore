package stream_test

import (
	"context"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

// panicConn is a client whose connection panics when it is written to.
type panicConn struct{}

func (panicConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	panic("write failed")
}

func (panicConn) Close() error { return nil }

// writeSignalConn is a healthy client that tells when a message was written to it.
type writeSignalConn struct{ wrote chan struct{} }

func (c writeSignalConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.wrote <- struct{}{}

	return nil
}

func (writeSignalConn) Close() error { return nil }

// TestWebsocket_WritePanic: a connection that panics when written to costs that client its connection (counted as a
// write error); the one writer of the pool goes on and serves the healthy client.
func TestWebsocket_WritePanic(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(1))
	good := writeSignalConn{wrote: make(chan struct{}, 1)}

	svc.Register(panicConn{}, setA)
	svc.Register(good, setA)
	svc.BroadcastFlagChanges(setA, notifier.DiffCache{})

	bound, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	select {
	case <-good.wrote:
	case <-bound.Done():
		require.Fail(t, "the healthy client was not served after the panic")
	}

	require.NoError(t, svc.WaitIdle(bound))
	assert.EqualValues(t, 1, svc.Stats().WriteErrors)
	assert.Equal(t, 1, svc.Connections())
	require.NoError(t, svc.Close(bound))
}
