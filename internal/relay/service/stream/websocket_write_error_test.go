package stream_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

// A write that fails while more messages wait for the client closes the connection once and removes the client,
// whatever ends the service at the same time.
func TestWebsocketWriteErrorWithQueuedMessagesClosesOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		closeSvc  bool
		wantConns int
	}{
		{name: "service stays open", wantConns: 0},
		{name: "service closes after the failure", closeSvc: true, wantConns: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(1))

			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conn := newMockConn()
			conn.gate = make(chan struct{})
			conn.failWith = errErrorWebsocketConnection
			svc.Register(conn, setA)

			// the first message is in the write, the second waits behind it
			svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
			svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
			close(conn.gate)

			waitIdle(t, svc)

			if tt.closeSvc {
				require.NoError(t, svc.Close(context.Background()))
			}

			assert.Equal(t, int64(1), conn.closes.Load(), "the failed connection is closed once")
			assert.Equal(t, tt.wantConns, svc.Connections())
			assert.Zero(t, svc.Stats().Pending)
		})
	}
}
