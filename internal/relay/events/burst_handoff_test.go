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

// TestDispatcher_CollectClientBurst sends many requests at once, each with several events handed over one by one, to a
// dispatcher whose queue and exporter hand-off hold all of them. A healthy exporter loses none: every accepted event
// reaches the manager, under every overflow policy, and no drop is counted. The hand-off is sized to the burst on
// purpose: with the default size, whether the worker outruns the manager depends on the scheduling of the machine, so
// that loss at a full hand-off is not a relation a test can pin. The drain deadlines are generous for the same reason:
// the volume is large, and a runner that is busy (race detector, atomic coverage, other packages) must not turn a
// slow drain into drops.
func TestDispatcher_CollectClientBurst(t *testing.T) {
	t.Parallel()

	const (
		drainBound = 5 * time.Minute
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
			disp := newDispatcher(
				t,
				&events.DispatcherConfig{
					NewManager: fac.build, QueueSize: total, HandoffSize: total, DrainTimeout: drainBound,
				},
			)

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
						for range perRequest {
							disp.CollectClient(ev(id))
							id++
						}
					}
				})
			}

			wg.Wait()

			shutdownCtx, stop := context.WithTimeout(context.Background(), drainBound)
			defer stop()

			_, err = disp.Shutdown(shutdownCtx)
			require.NoError(t, err)

			status := disp.Status()
			assert.Equal(t, uint64(total), status.Queue.Accepted)
			assert.Zero(t, status.Queue.Dropped.Total(), "no event is dropped when the queue holds them all")

			exp := statusOf(t, &status, "a")
			assert.Zero(t, exp.Dropped.Total(), "no event is dropped at the hand-off to the exporter")
			assert.Len(t, fac.of("a", 0).got(), total, "every accepted event reaches the manager")
		})
	}
}
