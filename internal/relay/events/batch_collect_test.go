package events_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// TestDispatcher_CollectClientBatch hands batches to a dispatcher whose workers do not run yet: the bound counts
// events, a batch that does not fit is taken up to the room, from its front, and the counters count events.
func TestDispatcher_CollectClientBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		batches       []int
		wantTaken     []int
		capacity      int
		wantLength    int
		wantQueueFull uint64
	}{
		{name: "fits", capacity: 10, batches: []int{4}, wantTaken: []int{4}, wantLength: 4},
		{name: "exactly full", capacity: 4, batches: []int{4}, wantTaken: []int{4}, wantLength: 4},
		{name: "partly", capacity: 5, batches: []int{3, 4}, wantTaken: []int{3, 2}, wantQueueFull: 2, wantLength: 5},
		{name: "full", capacity: 3, batches: []int{3, 2}, wantTaken: []int{3, 0}, wantQueueFull: 2, wantLength: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			disp := newDispatcher(t, &events.DispatcherConfig{NewManager: fac.build, QueueSize: tt.capacity})

			_, err := disp.Apply(context.Background(), defs("a"))
			require.NoError(t, err)

			id := 0
			total := 0
			taken := make([]int, 0, len(tt.batches))

			for _, size := range tt.batches {
				batch := make([]events.Event, 0, size)

				for range size {
					batch = append(batch, ev(id))
					id++
				}

				taken = append(taken, disp.CollectClientBatch(batch))

				kept := 0

				for _, event := range batch {
					if event != nil {
						kept++
					}
				}

				assert.Equal(t, taken[len(taken)-1], kept, "the events that were not taken are nil")

				total += kept
			}

			assert.Equal(t, tt.wantTaken, taken)

			status := disp.Status()
			assert.Equal(t, tt.wantLength, status.Queue.Length)
			assert.Equal(t, uint64(tt.wantLength), status.Queue.Accepted)
			assert.Equal(t, tt.wantQueueFull, status.Queue.Dropped.QueueFull)

			require.NoError(t, disp.Start(context.Background()))

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)
			assert.Len(t, fac.of("a", 0).got(), total, "every taken event is delivered, no other")

			final := disp.Status()
			assert.Zero(t, final.Queue.Length)
			assertGlobalAccounting(t, &final, uint64(total), "after the shutdown")
			assertExporterAccounting(t, &final, "after the shutdown")
		})
	}
}

// TestDispatcher_CollectClientBatchRefusals checks the events of a batch that never reach the queue: no exporter of
// their type, and a field over the bounds of a client.
func TestDispatcher_CollectClientBatchRefusals(t *testing.T) {
	t.Parallel()

	long := ev(1)
	long.Key = strings.Repeat("k", exporter.MaxEventStringBytes+1)

	tests := []struct {
		name          string
		batch         []events.Event
		wantTaken     int
		wantOversized uint64
	}{
		{name: "no events", batch: nil},
		{name: "oversized in the middle", batch: []events.Event{ev(1), long, ev(2)}, wantTaken: 2, wantOversized: 1},
		{name: "only oversized", batch: []events.Event{long}, wantOversized: 1},
		{name: "tracking without a tracking exporter", batch: []events.Event{
			&exporter.TrackingEvent{
				Kind: events.EventTypeTracking, ContextKind: "", UserKey: "u", CreationDate: 0, Key: "k",
				EvaluationContext: nil, TrackingDetails: nil,
			}, ev(3)}, wantTaken: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			disp := startDispatcher(t, fac, &events.DispatcherConfig{QueueSize: 16})

			_, err := disp.Apply(context.Background(), defs("a"))
			require.NoError(t, err)

			assert.Equal(t, tt.wantTaken, disp.CollectClientBatch(tt.batch))
			assert.Equal(t, tt.wantOversized, disp.Status().Queue.Dropped.Oversized)

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)
			assert.Len(t, fac.of("a", 0).got(), tt.wantTaken)
		})
	}
}

// TestDispatcher_CollectClientBatchAfterShutdown counts the events of a batch that came after the shutdown.
func TestDispatcher_CollectClientBatchAfterShutdown(t *testing.T) {
	t.Parallel()

	fac := newFactory()
	disp := startDispatcher(t, fac, &events.DispatcherConfig{QueueSize: 16})

	_, err := disp.Apply(context.Background(), defs("a"))
	require.NoError(t, err)

	_, err = disp.Shutdown(bounded(t))
	require.NoError(t, err)

	batch := []events.Event{ev(1), ev(2)}

	assert.Zero(t, disp.CollectClientBatch(batch))
	assert.Equal(t, []events.Event{nil, nil}, batch)
	assert.Equal(t, uint64(2), disp.Status().Queue.Dropped.Shutdown)
}
