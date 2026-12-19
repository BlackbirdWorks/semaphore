package events_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// TestDispatcher_CollectClientBatchBurst sends many requests at once, each with a batch of events, to a dispatcher
// whose queue holds all of them. The same events one by one lose none at the exporter hand-off, so the batches must
// lose none either: every accepted event reaches the manager, under every overflow policy, and no drop is counted.
func TestDispatcher_CollectClientBatchBurst(t *testing.T) {
	t.Parallel()

	const (
		requesters = 16
		requests   = 200
		perRequest = 50
		total      = requesters * requests * perRequest
	)

	tests := []struct {
		name   string
		policy string
	}{
		{name: "default", policy: ""},
		{name: "drop newest", policy: bootstrap.OverflowDropNewest},
		{name: "drop oldest", policy: bootstrap.OverflowDropOldest},
		{name: "block", policy: bootstrap.OverflowBlock},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			disp := newDispatcher(t, &events.DispatcherConfig{NewManager: fac.build, QueueSize: total})

			expDef := def("a", "v1")
			expDef.Pipeline = events.Pipeline{Overflow: tt.policy}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)
			require.NoError(t, disp.Start(context.Background()))

			var wg sync.WaitGroup

			for r := range requesters {
				wg.Go(func() {
					id := r * requests * perRequest

					for range requests {
						batch := make([]events.Event, 0, perRequest)

						for range perRequest {
							batch = append(batch, ev(id))
							id++
						}

						disp.CollectClientBatch(batch)
					}
				})
			}

			wg.Wait()

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			status := disp.Status()
			assert.Equal(t, uint64(total), status.Queue.Accepted)
			assert.Zero(t, status.Queue.Dropped.Total(), "no event is dropped when the queue holds them all")

			exp := statusOf(t, &status, "a")
			assert.Zero(t, exp.Dropped.Total(), "no event is dropped at the hand-off to the exporter")
			assert.Equal(t, total, len(fac.of("a", 0).got()), "every accepted event reaches the manager")
		})
	}
}

// TestDispatcher_CollectClientBatchStalledManager sends a batch of several chunks to an exporter whose manager takes
// nothing: the worker waits for room only while the hand-off drains (here the stall timer fires at once), so the
// batch is offered in full, the events that found no room are counted, and the shutdown completes.
func TestDispatcher_CollectClientBatchStalledManager(t *testing.T) {
	t.Parallel()

	const size = 500

	fac := newFactory()
	fac.gate = newGate(t)

	disp := newDispatcher(t, &events.DispatcherConfig{
		NewManager: fac.build, QueueSize: size, BatchSize: 64, HandoffSize: 50,
		After: func(time.Duration) <-chan time.Time {
			fired := make(chan time.Time, 1)
			fired <- time.Time{}

			return fired
		},
	})

	_, err := disp.Apply(context.Background(), defs("a"))
	require.NoError(t, err)
	require.NoError(t, disp.Start(context.Background()))

	batch := make([]events.Event, 0, size)

	for id := range size {
		batch = append(batch, ev(id))
	}

	assert.Equal(t, size, disp.CollectClientBatch(batch))

	close(fac.gate)

	_, err = disp.Shutdown(bounded(t))
	require.NoError(t, err)

	status := disp.Status()
	assert.Equal(t, uint64(size), status.Queue.Accepted)
	assertGlobalAccounting(t, &status, uint64(size), "after the shutdown")
	assertExporterAccounting(t, &status, "after the shutdown")
}
