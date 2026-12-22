package stream_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
)

// heldConn is a client whose write waits for the test: it counts the writes that entered and the ones that ended.
type heldConn struct {
	gate    chan struct{}
	entered chan struct{}
	writes  atomic.Int64
}

// swapDiff is the diff of the swap with the number: it adds one flag named after it.
func swapDiff(name string) notifier.DiffCache {
	return notifier.DiffCache{Added: map[string]flagdef.Flag{name: &flagdef.InternalFlag{}}}
}

func newHeldConn() *heldConn {
	return &heldConn{gate: make(chan struct{}), entered: make(chan struct{}, 64)}
}

func (c *heldConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.entered <- struct{}{}

	<-c.gate

	c.writes.Add(1)

	return nil
}

func (*heldConn) Close() error { return nil }

// A connection that was given the state of a swap never gets the message of an older swap, whatever the order the
// broadcasts arrive in, and the service counts what it did not write.
func TestWebsocketNeverWritesAMessageOlderThanTheStateOfTheClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		swaps    []uint64
		want     []string
		baseline uint64
		stale    uint64
	}{
		{
			name:     "after the state of swap 6",
			baseline: 6,
			swaps:    []uint64{5, 6, 7},
			want:     []string{"f6", "f7"},
			stale:    1,
		},
		{name: "swap 7 then the late swap 6", baseline: 0, swaps: []uint64{7, 6}, want: []string{"f7"}, stale: 1},
		{name: "in order", baseline: 5, swaps: []uint64{6, 7, 8}, want: []string{"f6", "f7", "f8"}},
		{name: "no order known", baseline: 0, swaps: []uint64{0, 0}, want: []string{"f0", "f0"}},
		{name: "no order known after a swap", baseline: 0, swaps: []uint64{7, 0}, want: []string{"f7"}, stale: 1},
		{name: "no order known after the baseline", baseline: 6, swaps: []uint64{0, 7}, want: []string{"f7"}, stale: 1},
		{
			name:     "late swap between newer ones",
			baseline: 2,
			swaps:    []uint64{4, 3, 5},
			want:     []string{"f4", "f5"},
			stale:    1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter()
			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true), stream.WithLimiter(limiter))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			client := dial(t)
			svc.Register(client, "set")
			svc.Baseline(client, tt.baseline)

			for _, snapshot := range tt.swaps {
				svc.BroadcastChange("set", snapshot, swapDiff("f"+digit(snapshot)))
			}

			for _, flag := range tt.want {
				assert.Equal(t, string(encoded(t, swapDiff(flag))), string(client.next(t)))
			}

			waitIdle(t, svc)
			assert.Equal(t, uint64(len(tt.want)), svc.Stats().Writes)
			assert.Equal(t, tt.stale, svc.Stats().Stale)
			assert.Equal(t, tt.stale, limiter.Stats().Stale[stream.TransportWebsocket])
		})
	}
}

// The baseline can come after messages were queued: a writer drops those that are older than the state of the client,
// and writes the others in order, the one of the swap of the baseline included.
func TestWebsocketBaselineAfterTheMessagesWereQueued(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	client := newHeldConn()
	svc.Register(client, "set")

	// swap 1 is in the write that does not return; 2, 3 and 4 wait for the client
	svc.BroadcastChange("set", 1, swapDiff("f1"))
	awaitSignal(t, client.entered, "the first write did not start")

	for snapshot := uint64(2); snapshot <= 4; snapshot++ {
		svc.BroadcastChange("set", snapshot, swapDiff("f"+string(rune('0'+snapshot))))
	}

	// the client was given the state of swap 3
	svc.Baseline(client, 3)

	close(client.gate)
	waitIdle(t, svc)

	// swap 1 was in flight, swap 2 is older than the state of the client, swaps 3 and 4 are written
	assert.Equal(t, int64(3), client.writes.Load())
	assert.Equal(t, uint64(1), svc.Stats().Stale)
	assert.Zero(t, svc.Stats().Pending)
}

// A message with no order known that waits for a client that is not given its state yet is dropped when the baseline
// comes after it: it is older than the state of the client, as any message of an older swap is.
func TestWebsocketNoOrderKnownMessageQueuedBeforeTheBaselineIsDropped(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	client := dial(t)
	svc.RegisterAnonymous(client, "set")

	// nothing is written to the client before its baseline; the message with no order waits for it
	svc.BroadcastChange("set", 0, swapDiff("f0"))
	svc.Baseline(client, 6)
	svc.BroadcastChange("set", 7, swapDiff("f7"))

	assert.Equal(t, string(encoded(t, swapDiff("f7"))), string(client.next(t)))
	waitIdle(t, svc)

	assert.Equal(t, uint64(1), svc.Stats().Stale)
	assert.Zero(t, svc.Stats().Pending)
}

// A client that does not read delays no other flag set: the broadcast of one flag set never waits for the clients of
// another, and a message that is not newer than the state of a client is dropped without a writer.
func TestWebsocketStalledFlagSetDoesNotDelayTheNewestOfAnother(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	stalled := newHeldConn()
	svc.Register(stalled, "one")
	svc.BroadcastChange("one", 1, swapDiff("f1"))
	awaitSignal(t, stalled.entered, "the first write did not start")

	healthy := dial(t)
	svc.Register(healthy, "two")
	svc.Baseline(healthy, 4)

	svc.BroadcastChange("two", 4, swapDiff("f4"))
	svc.BroadcastChange("two", 5, swapDiff("f5"))

	// the swap of the baseline is sent, then the newer one
	assert.Equal(t, string(encoded(t, swapDiff("f4"))), string(healthy.next(t)))
	assert.Equal(t, string(encoded(t, swapDiff("f5"))), string(healthy.next(t)))

	close(stalled.gate)
	waitIdle(t, svc)
}

// A keyed connection gets its baseline after it is activated: the order of the calls of the handler.
func TestWebsocketKeyedConnectionBaseline(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	client := dial(t)
	svc.RegisterKeyed(client, "set", "key")
	require.True(t, svc.Activate(client))
	svc.Baseline(client, 9)

	svc.BroadcastChange("set", 8, swapDiff("f8"))
	svc.BroadcastChange("set", 10, swapDiff("fa"))

	assert.Equal(t, string(encoded(t, swapDiff("fa"))), string(client.next(t)))
	waitIdle(t, svc)
	assert.Equal(t, uint64(1), svc.Stats().Stale)

	// a connection that was never registered has no baseline to set
	svc.Baseline(newMockConn(), 1)
}
