package stream_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

var errWaitEnded = errors.New("the wait ended")

// fixed is a jitter source that gives the same value every time.
func fixed(value float64) func() float64 { return func() float64 { return value } }

// acquireTogether sends count goroutines that acquire a slot at the same moment. It returns how many were granted and
// refused, and the reason of a refusal.
func acquireTogether(
	t *testing.T, limiter *stream.Limiter, transport stream.Transport, count int,
) (int64, int64, uint32) {
	t.Helper()

	var (
		granted, refused atomic.Int64
		reason           atomic.Uint32
		start            = make(chan struct{})
		group            sync.WaitGroup
	)

	for range count {
		group.Go(func() {
			<-start

			slot, why, ok := limiter.Acquire(t.Context(), transport)
			if ok {
				granted.Add(1)
				t.Cleanup(slot.Release)

				return
			}

			refused.Add(1)
			reason.Store(uint32(why))
		})
	}

	close(start)
	group.Wait()

	return granted.Load(), refused.Load(), reason.Load()
}

func TestLimiter_Acquire(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		wantOpenByKind  [2]int64
		wantOK          int
		simultaneous    int
		preOpened       int
		wantRefused     int
		wantOpen        int
		max             int
		wantRefusedCap  uint64
		wantRefusedDrop uint64
		drain           bool
		transport       stream.Transport
		wantReason      stream.Reason
	}{
		{
			name: "under the cap takes a slot", max: 2, preOpened: 1, simultaneous: 1, wantOK: 1, wantOpen: 2,
			wantOpenByKind: [2]int64{2, 0},
		},
		{
			name: "at the cap is refused for the cap", max: 2, preOpened: 2, simultaneous: 1, wantRefused: 1,
			wantReason: stream.ReasonCap, wantOpen: 2, wantOpenByKind: [2]int64{2, 0}, wantRefusedCap: 1,
		},
		{
			name: "no cap never refuses", max: 0, preOpened: 50, simultaneous: 1, wantOK: 1, wantOpen: 51,
			wantOpenByKind: [2]int64{51, 0},
		},
		{
			name:           "websocket and SSE share the cap",
			max:            2,
			preOpened:      2,
			simultaneous:   1,
			transport:      stream.TransportWebsocket,
			wantRefused:    1,
			wantReason:     stream.ReasonCap,
			wantOpen:       2,
			wantOpenByKind: [2]int64{2, 0},
			wantRefusedCap: 1,
		},
		{
			name: "a replica that drains refuses for draining", max: 5, simultaneous: 1, drain: true, wantRefused: 1,
			wantReason: stream.ReasonDraining, wantRefusedDrop: 1,
		},
		{
			name: "N+1 simultaneous connects never get N+1 streams", max: 8, simultaneous: 9, wantOK: 8, wantRefused: 1,
			wantReason: stream.ReasonCap, wantOpen: 8, wantOpenByKind: [2]int64{8, 0}, wantRefusedCap: 1,
		},
		{
			name: "64 simultaneous connects on a cap of 10 take exactly 10", max: 10, simultaneous: 64, wantOK: 10,
			wantRefused: 54, wantReason: stream.ReasonCap, wantOpen: 10, wantOpenByKind: [2]int64{10, 0},
			wantRefusedCap: 54,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter(stream.WithMaxStreams(tt.max))

			for range tt.preOpened {
				slot, _, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
				require.True(t, ok)

				t.Cleanup(slot.Release)
			}

			if tt.drain {
				require.NoError(t, limiter.Drain(t.Context(), 0, nil))
			}

			granted, refused, reason := acquireTogether(t, limiter, tt.transport, tt.simultaneous)

			assert.Equal(t, int64(tt.wantOK), granted)
			assert.Equal(t, int64(tt.wantRefused), refused)

			if tt.wantRefused > 0 {
				assert.Equal(t, uint32(tt.wantReason), reason)
			}

			assert.Equal(t, tt.wantOpen, limiter.Open())

			stats := limiter.Stats()
			assert.Equal(t, int64(tt.max), stats.Max)
			assert.Equal(t, tt.wantRefusedCap, stats.Refused[tt.transport][stream.ReasonCap])
			assert.Equal(t, tt.wantRefusedDrop, stats.Refused[tt.transport][stream.ReasonDraining])

			if tt.wantOpen > 0 && tt.transport == stream.TransportSSE {
				assert.Equal(t, tt.wantOpenByKind, stats.Open)
			}
		})
	}
}

func TestSlot_Release(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		releases      int
		wantOpen      int
		wantCancelled int32
		wantNextOK    bool
	}{
		{name: "the slot is free for the next stream", releases: 1, wantOpen: 0, wantCancelled: 1, wantNextOK: true},
		{name: "a second release counts once", releases: 3, wantOpen: 0, wantCancelled: 1, wantNextOK: true},
		{name: "no release keeps the slot", releases: 0, wantOpen: 1, wantCancelled: 0, wantNextOK: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter(stream.WithMaxStreams(1))

			slot, _, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
			require.True(t, ok)

			var cancelled atomic.Int32

			slot.Bind(func() { cancelled.Add(1) })

			for range tt.releases {
				slot.Release()
			}

			assert.Equal(t, tt.wantOpen, limiter.Open())
			assert.Equal(t, tt.wantCancelled, cancelled.Load())

			next, _, nextOK := limiter.Acquire(t.Context(), stream.TransportWebsocket)
			assert.Equal(t, tt.wantNextOK, nextOK)

			if nextOK {
				next.Release()
			}
		})
	}
}

func TestSlot_Bind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		closeFirst    bool
		wantCancelled int32
	}{
		{name: "bound before the drain, the drain ends the stream", closeFirst: false, wantCancelled: 1},
		{name: "bound after the drain, the stream ends at once", closeFirst: true, wantCancelled: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter(stream.WithJitter(fixed(0)))

			slot, _, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
			require.True(t, ok)

			var cancelled atomic.Int32

			cancel := func() { cancelled.Add(1) }
			wait := func(context.Context, time.Duration) error { return nil }

			if !tt.closeFirst {
				slot.Bind(cancel)
			}

			require.NoError(t, limiter.Drain(t.Context(), time.Second, wait))

			if tt.closeFirst {
				slot.Bind(cancel)
			}

			assert.Equal(t, tt.wantCancelled, cancelled.Load())
			slot.Release()
		})
	}
}

func TestLimiter_Drain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr        error
		name           string
		jitters        []float64
		wantWaits      []time.Duration
		wantClosedAt   []int
		window         time.Duration
		streams        int
		failOnWait     int
		releaseOnWait  int
		wantReleased   int
		wantRefusesNew bool
		concurrent     int
	}{
		{
			name: "one stream closes at its moment and the rest of the window is waited", window: 8 * time.Second,
			jitters: []float64{0.25}, streams: 1, wantWaits: []time.Duration{2 * time.Second, 6 * time.Second},
			wantClosedAt: []int{0, 1}, wantRefusesNew: true,
		},
		{
			name: "a stream that ends by itself during the drain is not closed twice", window: 8 * time.Second,
			jitters: []float64{0.5}, streams: 1, releaseOnWait: 1,
			wantWaits:    []time.Duration{4 * time.Second, 4 * time.Second},
			wantClosedAt: []int{0, 1}, wantReleased: 1, wantRefusesNew: true,
		},
		{
			name:   "streams that ask while the drain starts are refused or in its schedule, none is left out",
			window: 4 * time.Second, jitters: []float64{0}, concurrent: 64, wantRefusesNew: true,
		},
		{
			name:   "the streams close one by one, spread over the window, and the waits add up to it",
			window: 8 * time.Second, jitters: []float64{0.5, 0.25, 0.75}, streams: 3,
			wantWaits:      []time.Duration{2 * time.Second, 2 * time.Second, 2 * time.Second, 2 * time.Second},
			wantClosedAt:   []int{0, 1, 2, 3},
			wantRefusesNew: true,
		},
		{
			name: "streams with the same moment close together", window: 10 * time.Second,
			jitters: []float64{0.5}, streams: 2,
			wantWaits:      []time.Duration{5 * time.Second, 0, 5 * time.Second},
			wantClosedAt:   []int{0, 1, 2},
			wantRefusesNew: true,
		},
		{
			name: "no stream: the one wait is the window", window: 4 * time.Second, jitters: []float64{0},
			wantWaits: []time.Duration{4 * time.Second}, wantClosedAt: []int{0}, wantRefusesNew: true,
		},
		{
			name: "a window of zero closes nothing and waits for nothing", window: 0, jitters: []float64{0}, streams: 2,
			wantRefusesNew: true,
		},
		{
			name: "the wait ends: the drain stops and says so", window: 8 * time.Second, jitters: []float64{0.5, 0.25},
			streams: 2, failOnWait: 2, wantWaits: []time.Duration{2 * time.Second, 2 * time.Second},
			wantClosedAt: []int{0, 1}, wantErr: errWaitEnded, wantRefusesNew: true,
		},
		{
			name: "a source outside [0, 1) stays inside the window", window: 4 * time.Second, jitters: []float64{7, -3},
			streams:   2,
			wantWaits: []time.Duration{0, 4 * time.Second, 0}, wantClosedAt: []int{0, 1, 2}, wantRefusesNew: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var next atomic.Int64

			source := func() float64 {
				index := int(next.Add(1)-1) % len(tt.jitters)

				return tt.jitters[index]
			}

			var (
				limiter  *stream.Limiter
				closed   sync.Map
				slots    []*stream.Slot
				waits    []time.Duration
				closedAt []int
				wait     func(context.Context, time.Duration) error
			)

			closedCount := func() int {
				count := 0

				closed.Range(func(any, any) bool {
					count++

					return true
				})

				return count
			}

			opts := []stream.Option{stream.WithJitter(source)}

			limiter = stream.NewLimiter(opts...)

			if tt.concurrent > 0 {
				assertConcurrentDrain(t, limiter, tt.window, tt.concurrent)

				return
			}

			slots = openBoundSlots(t, limiter, tt.streams, &closed)

			wait = func(_ context.Context, delay time.Duration) error {
				waits = append(waits, delay)
				closedAt = append(closedAt, closedCount())

				if tt.releaseOnWait > 0 && len(waits) == tt.releaseOnWait {
					slots[0].Release()
				}

				if tt.failOnWait > 0 && len(waits) == tt.failOnWait {
					return errWaitEnded
				}

				return nil
			}

			err := limiter.Drain(t.Context(), tt.window, wait)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantWaits, waits)
			assert.Equal(t, tt.wantClosedAt, closedAt)
			assert.Equal(t, tt.streams-tt.wantReleased, limiter.Open())

			_, reason, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
			assert.Equal(t, !tt.wantRefusesNew, ok)
			assert.Equal(t, stream.ReasonDraining, reason)
		})
	}
}

// openBoundSlots opens n streams that record their number in closed when the limiter closes them.
func openBoundSlots(t *testing.T, limiter *stream.Limiter, n int, closed *sync.Map) []*stream.Slot {
	t.Helper()

	slots := make([]*stream.Slot, 0, n)

	for i := range n {
		slot, _, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
		require.True(t, ok)

		slots = append(slots, slot)

		slot.Bind(func() { closed.Store(i, true) })
	}

	return slots
}

// assertConcurrentDrain asks for streams from many goroutines while the drain runs, and checks the invariant exactly:
// every stream is refused with the draining answer or was closed by the drain, and none is open at the end. Nothing
// here depends on timing: the goroutines start together and every interleaving must give the same answer.
func assertConcurrentDrain(t *testing.T, limiter *stream.Limiter, window time.Duration, streams int) {
	t.Helper()

	var (
		start    = make(chan struct{})
		group    sync.WaitGroup
		admitted atomic.Int64
		refused  atomic.Int64
		closed   atomic.Int64
		slots    sync.Map
		drainErr error
	)

	for range streams {
		group.Go(func() {
			<-start

			slot, reason, ok := limiter.Acquire(t.Context(), stream.TransportSSE)
			if !ok {
				assert.Equal(t, stream.ReasonDraining, reason)
				refused.Add(1)

				return
			}

			admitted.Add(1)
			slot.Bind(func() { closed.Add(1) })
			slots.Store(slot, struct{}{})
		})
	}

	group.Go(func() {
		<-start

		drainErr = limiter.Drain(t.Context(), window, func(context.Context, time.Duration) error { return nil })
	})

	close(start)
	group.Wait()

	require.NoError(t, drainErr)

	assert.Equal(t, int64(streams), admitted.Load()+refused.Load())
	assert.Equal(t, admitted.Load(), closed.Load(), "every admitted stream is in the schedule of the drain, and closed")

	slots.Range(func(key, _ any) bool {
		//nolint:errcheck // optional type assertion in test fake or helper
		slot, _ := key.(*stream.Slot)
		slot.Release()

		return true
	})

	assert.Zero(t, limiter.Open())
}

func TestLimiter_RetryAfter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantValue string
		min       time.Duration
		max       time.Duration
		jitter    float64
	}{
		{name: "the start of the window", min: time.Second, max: 15 * time.Second, jitter: 0, wantValue: "1"},
		{name: "the middle of the window", min: time.Second, max: 15 * time.Second, jitter: 0.5, wantValue: "8"},
		{name: "the end of the window", min: time.Second, max: 15 * time.Second, jitter: 0.999999, wantValue: "15"},
		{name: "whole seconds round up", min: time.Second, max: 2500 * time.Millisecond, jitter: 0.9, wantValue: "3"},
		{
			name: "a window without a whole second rounds up, past its upper bound", min: 1500 * time.Millisecond,
			max: 1500 * time.Millisecond, jitter: 0.5, wantValue: "2",
		},
		{name: "a window that is off says one second", min: 0, max: 0, jitter: 0.9, wantValue: "1"},
		{
			name:      "a source above one stays in the window",
			min:       time.Second,
			max:       5 * time.Second,
			jitter:    9,
			wantValue: "5",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter(
				stream.WithReconnectWindow(tt.min, tt.max),
				stream.WithJitter(fixed(tt.jitter)),
			)

			assert.Equal(t, []string{tt.wantValue}, limiter.RetryAfter())
		})
	}
}

func TestTransport_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		want      string
		transport stream.Transport
	}{
		{name: "sse", transport: stream.TransportSSE, want: "sse"},
		{name: "websocket", transport: stream.TransportWebsocket, want: "websocket"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.transport.String())
		})
	}
}

func TestReason_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		want   string
		reason stream.Reason
	}{
		{name: "cap", reason: stream.ReasonCap, want: "cap"},
		{name: "draining", reason: stream.ReasonDraining, want: "draining"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.reason.String())
		})
	}
}
