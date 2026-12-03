package stream_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

// gatedLive is a live websocket connection whose first writes wait for the test: entered gets a signal when a write
// starts, the writes go on when gate is closed.
type gatedLive struct {
	*liveConn

	gate    chan struct{}
	entered chan struct{}
}

func (g *gatedLive) WritePrepared(msg *websocket.PreparedMessage, timeout time.Duration) error {
	g.entered <- struct{}{}

	<-g.gate

	return g.liveConn.WritePrepared(msg, timeout)
}

// A diff that a writer already took when the baseline comes is written: it is in flight and cannot be called back. It
// is written once, before the ones that were queued behind it, nothing is lost and the order of the swaps is kept. The
// diff names the flags with their new values, so a client that was given the state of that swap by its baseline only
// applies it again (the handler's connections are held until their baseline, so it does not happen to them: see
// TestWebsocketHeldConnectionGetsNothingBeforeItsBaseline). Messages that were still queued and are not newer than
// the baseline are dropped (and counted).
func TestWebsocketBaselineAfterAWriterTookTheDiff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		want      []string
		baseline  uint64
		wantStale uint64
	}{
		{
			name: "baseline of the swap queued behind the one in flight drops it", baseline: 7,
			want: []string{"f6", "f8"}, wantStale: 1,
		},
		{
			name: "baseline above the queued swaps drops them, the one in flight is still written", baseline: 8,
			want: []string{"f6"}, wantStale: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketService()
			t.Cleanup(svc.Close)

			client := &gatedLive{liveConn: dial(t), gate: make(chan struct{}), entered: make(chan struct{}, 8)}
			svc.Register(client, "set")

			// swap 6 is taken by a writer, which waits in the write
			svc.BroadcastChange("set", 6, swapDiff("f6"))
			awaitSignal(t, client.entered, "the writer did not take the first diff")

			svc.BroadcastChange("set", 7, swapDiff("f7"))
			svc.BroadcastChange("set", 8, swapDiff("f8"))
			svc.Baseline(client, tt.baseline)

			close(client.gate)

			for _, flag := range tt.want {
				assert.Equal(t, string(encoded(t, swapDiff(flag))), string(client.next(t)))
			}

			waitIdle(t, svc)
			assert.Equal(t, uint64(len(tt.want)), svc.Stats().Writes)
			assert.Equal(t, tt.wantStale, svc.Stats().Stale)
			assert.Zero(t, svc.Stats().Pending)
		})
	}
}

// Acquire refuses a draining replica before it takes the lock of the limiter: while a drain holds the lock (it asks
// the jitter source for the moment of every open stream under it), a stream that asks is refused at once with the
// reason draining, counted, and never enters the schedule of the drain. The slot that was open at the start is
// closed, and the lock is free again afterwards.
func TestLimiter_AcquireIsRefusedWhileTheDrainHoldsTheLock(t *testing.T) {
	t.Parallel()

	inJitter := make(chan struct{})
	release := make(chan struct{})

	var once sync.Once

	limiter := stream.NewLimiter(stream.WithJitter(func() float64 {
		once.Do(func() { close(inJitter) })
		<-release

		return 0
	}))

	open, _, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
	require.True(t, ok)

	closed := make(chan struct{}, 2)

	open.Bind(func() { closed <- struct{}{} })

	drained := make(chan error, 1)

	go func() {
		drained <- limiter.Drain(t.Context(), time.Second, func(context.Context, time.Duration) error { return nil })
	}()

	awaitSignal(t, inJitter, "the drain did not reach the schedule")

	// the drain holds the lock now
	type result struct {
		reason stream.Reason
		ok     bool
	}

	answers := make(chan result, 1)

	go func() {
		slot, reason, granted := limiter.Acquire(t.Context(), stream.TransportWebsocket)
		if slot != nil {
			slot.Release()
		}

		answers <- result{reason: reason, ok: granted}
	}()

	select {
	case got := <-answers:
		assert.False(t, got.ok)
		assert.Equal(t, stream.ReasonDraining, got.reason)
	case <-budget(t).Done():
		require.FailNow(t, "Acquire waited for the lock of the drain instead of refusing the draining replica")
	}

	close(release)
	require.NoError(t, <-drained)
	awaitSignal(t, closed, "the stream open at the start of the drain was not closed")

	stats := limiter.Stats()
	assert.EqualValues(t, 1, stats.Refused[stream.TransportWebsocket][stream.ReasonDraining])
	assert.Equal(t, 1, limiter.Open(), "the closed stream keeps its slot until its handler releases it")

	open.Release()
	assert.Zero(t, limiter.Open())
}
