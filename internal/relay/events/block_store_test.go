//go:build !docker

package events_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// blockRig is one dispatcher whose exporter holds its first flush, with the third event waiting for room.
type blockRig struct {
	disp    *events.Dispatcher
	held    *gatedExporter
	tim     *dueTimers
	gate    chan struct{}
	status  func() events.ExporterStatus
	stop    func(ctx context.Context)
	policy  string
	timeout time.Duration
}

// storeDef is an exporter whose store holds two events and flushes at one: a stuck exporter fills it at once.
func storeDef(name, identity string, exp exporter.Exporter, pipe *events.Pipeline) events.ExporterDef {
	exporterDef := events.NewExporterDef(&events.ExporterDefParams{
		Name: name, Kind: kindFile, Identity: identity, Exporter: exp,
		Config: exporter.Config{
			MaxEventInMemory: 1, MaxQueuedEvents: 2, MaxBytes: -1, FlushInterval: time.Hour,
			Exporter: nil, Now: nil, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
		},
	})
	exporterDef.Pipeline = *pipe

	return exporterDef
}

// shortWaitManager is the engine manager with a flush wait budget of one nanosecond: the wait of the other policies
// for a running flush is over at once, so only the block policy can wait for room.
func shortWaitManager() func(string, exporter.Config, *slog.Logger) events.EventManager {
	return func(_ string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
		return exporter.NewManager[events.Event](
			[]exporter.Config{cfg}, 0, logger, exporter.WithFlushWaitBudget(time.Nanosecond),
		)
	}
}

// act runs what the row does after the third event found the store full, and opens the gate where the row needs it.
func (r *blockRig) act(t *testing.T, how string) {
	t.Helper()

	switch how {
	case actRelease:
		close(r.gate)
		// the wait ends on the room the flush made, not on a shutdown
		require.Eventually(t, func() bool { return r.held.exported.Load() == 3 }, wait, time.Millisecond)
	case actExpire:
		await(t, r.tim.armed, "the third event to wait for room")
		r.tim.advance(r.timeout)
		require.Eventually(t, func() bool { return r.status().Dropped.BlockTimeout == 1 }, wait, time.Millisecond)
		close(r.gate)
	case actShutdown, actCancel:
		ctx := context.Background()
		if how == actCancel {
			ctx = canceled()
		}

		r.stop(ctx)
		require.Eventually(t, func() bool { return r.status().Dropped.Overflow == 1 }, wait, time.Millisecond)
		close(r.gate)
	case actReload:
		applied := make(chan error, 1)

		go func() {
			_, applyErr := r.disp.Apply(context.Background(), []events.ExporterDef{
				storeDef("a", "v2", &nopExporter{}, &events.Pipeline{Overflow: r.policy, BlockTimeout: r.timeout}),
			})
			applied <- applyErr
		}()

		require.Eventually(t, func() bool { return r.status().Dropped.Overflow == 1 }, wait, time.Millisecond)
		close(r.gate)
		require.NoError(t, <-applied)
	default:
		require.Eventually(t, func() bool { return r.status().Dropped.Overflow == 1 }, wait, time.Millisecond)
		close(r.gate)
	}

	if how != actShutdown && how != actCancel {
		r.stop(bounded(t))
	}
}

func TestDispatcher_BlockWaitsForRoomInTheStore(t *testing.T) {
	t.Parallel()

	const timeout = 10 * time.Second

	tests := []struct {
		name   string
		policy string
		// act runs after the third event found the store full
		act              string
		wantExported     uint64
		wantOverflow     uint64
		wantBlockTimeout uint64
	}{
		{
			name: "room freed within the budget keeps every event", policy: bootstrap.OverflowBlock, act: actRelease,
			wantExported: 3,
		},
		{
			name: "budget used drops one event counted as a block timeout", policy: bootstrap.OverflowBlock,
			act: actExpire, wantExported: 2, wantBlockTimeout: 1,
		},
		{
			name: "shutdown ends the wait before the budget", policy: bootstrap.OverflowBlock,
			act: actShutdown, wantExported: 2, wantOverflow: 1,
		},
		{
			name: "cancelled shutdown ends the wait before the budget", policy: bootstrap.OverflowBlock,
			act: actCancel, wantExported: 2, wantOverflow: 1,
		},
		{
			name: "reload ends the wait before the budget", policy: bootstrap.OverflowBlock,
			act: actReload, wantExported: 2, wantOverflow: 1,
		},
		{
			name: "dropNewest drops at once", policy: bootstrap.OverflowDropNewest, act: "drop",
			wantExported: 2, wantOverflow: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newDueTimers()
			gate := newGate(t)
			held := &gatedExporter{gate: gate, entered: make(chan struct{})}

			disp := newDispatcher(t, &events.DispatcherConfig{
				BatchSize: 8, HandoffSize: 16, After: tim.after, Now: tim.now, NewManager: shortWaitManager(),
			})
			require.NoError(t, disp.Start(context.Background()))

			_, err := disp.Apply(context.Background(), []events.ExporterDef{
				storeDef("a", "v1", held, &events.Pipeline{Overflow: tt.policy, BlockTimeout: timeout}),
			})
			require.NoError(t, err)

			for i := range 3 {
				require.True(t, disp.Collect(ev(i)))

				if i == 0 {
					await(t, held.entered, "the exporter to hold the first flush")
				}
			}

			status := func() events.ExporterStatus { return statusOf(t, new(disp.Status()), "a") }

			require.Eventually(t, func() bool { return status().Handed == 3 }, wait, time.Millisecond,
				"the events to be handed")

			shutdown := make(chan error, 1)
			rig := &blockRig{
				disp: disp, held: held, tim: tim, gate: gate, policy: tt.policy, timeout: timeout, status: status,
				stop: func(ctx context.Context) {
					go func() {
						_, stopErr := disp.Shutdown(ctx)
						shutdown <- stopErr
					}()
				},
			}

			rig.act(t, tt.act)

			stopErr := <-shutdown
			if tt.act != actCancel {
				require.NoError(t, stopErr)
			}

			got := status()

			if tt.act == actCancel {
				// the cut drain abandons the flush: what was exported depends on how far it got, never more than the
				// events that were kept
				assert.LessOrEqual(t, held.exported.Load(), tt.wantExported)
			} else {
				assert.Equal(t, tt.wantExported, held.exported.Load())
			}

			assert.Equal(t, tt.wantOverflow, got.Dropped.Overflow)
			assert.Equal(t, tt.wantBlockTimeout, got.Dropped.BlockTimeout)

			// every offered event is exported or counted in one drop reason, none twice and none uncounted
			assert.Equal(t, uint64(3), got.Handed)
			assert.Equal(t, got.Handed, got.Exported+got.Dropped.Total()+got.Queued,
				"delivered plus dropped is offered")
		})
	}
}

func TestDispatcher_BlockSlowExporterDelaysOnlyItself(t *testing.T) {
	t.Parallel()

	tim := newDueTimers()
	gate := newGate(t)
	held := &gatedExporter{gate: gate, entered: make(chan struct{})}
	healthy := &nopExporter{}

	disp := newDispatcher(t, &events.DispatcherConfig{
		BatchSize: 8, HandoffSize: 16, After: tim.after, Now: tim.now, NewManager: shortWaitManager(),
	})
	require.NoError(t, disp.Start(context.Background()))

	pipe := &events.Pipeline{Overflow: bootstrap.OverflowBlock, BlockTimeout: time.Hour}
	_, err := disp.Apply(context.Background(), []events.ExporterDef{
		storeDef("a", "v1", held, pipe), storeDef("b", "v1", healthy, pipe),
	})
	require.NoError(t, err)

	for i := range 3 {
		require.True(t, disp.Collect(ev(i)))
	}

	count := func() int {
		healthy.mu.Lock()
		defer healthy.mu.Unlock()

		total := 0
		for _, batch := range healthy.events {
			total += len(batch)
		}

		return total
	}

	require.Eventually(t, func() bool { return count() == 3 }, wait, time.Millisecond)

	got := statusOf(t, new(disp.Status()), "b")
	assert.Zero(t, got.Dropped.BlockTimeout+got.Dropped.Overflow, "the healthy exporter lost nothing")

	close(gate)
	require.Eventually(t, func() bool { return held.exported.Load() == 3 }, wait, time.Millisecond)

	_, err = disp.Shutdown(bounded(t))
	require.NoError(t, err)

	assert.Equal(t, uint64(3), held.exported.Load(), "the stuck exporter kept all three too once it let go")
}
