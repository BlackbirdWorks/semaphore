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

// storeDef is an exporter whose store holds two events and flushes at one: a stuck exporter fills it at once.
func storeDef(name, identity string, exp exporter.Exporter, pipe events.Pipeline) events.ExporterDef {
	exporterDef := def(name, identity)
	exporterDef = events.NewExporterDef(&events.ExporterDefParams{
		Name: name, Kind: kindFile, Identity: identity, Exporter: exp,
		Config: exporter.Config{
			MaxEventInMemory: 1, MaxQueuedEvents: 2, MaxBytes: -1, FlushInterval: time.Hour,
		},
	})
	exporterDef.Pipeline = pipe

	return exporterDef
}

// shortWaitManager is the engine manager with a flush wait budget of one nanosecond: the wait of the other policies
// for a running flush is over at once, so only the block policy can wait for room.
func shortWaitManager(_ string, cfg exporter.Config, logger *slog.Logger) events.EventManager {
	return exporter.NewManager[events.Event](
		[]exporter.Config{cfg},
		0,
		logger,
		exporter.WithFlushWaitBudget(time.Nanosecond),
	)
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
			name: "room freed within the budget keeps every event", policy: bootstrap.OverflowBlock, act: "release",
			wantExported: 3,
		},
		{
			name: "budget used drops one event counted as a block timeout", policy: bootstrap.OverflowBlock,
			act: "expire", wantExported: 2, wantBlockTimeout: 1,
		},
		{
			name: "shutdown ends the wait before the budget", policy: bootstrap.OverflowBlock,
			act: "shutdown", wantExported: 2, wantOverflow: 1,
		},
		{
			name: "cancelled shutdown ends the wait before the budget", policy: bootstrap.OverflowBlock,
			act: "cancel", wantExported: 2, wantOverflow: 1,
		},
		{
			name: "reload ends the wait before the budget", policy: bootstrap.OverflowBlock,
			act: "reload", wantExported: 2, wantOverflow: 1,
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
				BatchSize: 8, HandoffSize: 16, After: tim.after, Now: tim.now, NewManager: shortWaitManager,
			})
			require.NoError(t, disp.Start(context.Background()))

			_, err := disp.Apply(context.Background(), []events.ExporterDef{
				storeDef("a", "v1", held, events.Pipeline{Overflow: tt.policy, BlockTimeout: timeout}),
			})
			require.NoError(t, err)

			for i := range 3 {
				require.True(t, disp.Collect(ev(i)))

				if i == 0 {
					await(t, held.entered, "the exporter to hold the first flush")
				}
			}

			status := func() events.ExporterStatus { return statusOf(t, new(disp.Status()), "a") }

			require.Eventually(
				t,
				func() bool { return status().Handed == 3 },
				wait,
				time.Millisecond,
				"the events to be handed",
			)

			shutdown := make(chan error, 1)
			stop := func(ctx context.Context) {
				go func() {
					_, stopErr := disp.Shutdown(ctx)
					shutdown <- stopErr
				}()
			}

			switch tt.act {
			case "release":
				close(gate)
				// the wait ends on the room the flush made, not on a shutdown
				require.Eventually(t, func() bool { return held.exported.Load() == 3 }, wait, time.Millisecond)
			case "expire":
				await(t, tim.armed, "the third event to wait for room")
				tim.advance(timeout)
				require.Eventually(t, func() bool { return status().Dropped.BlockTimeout == 1 }, wait, time.Millisecond)
				close(gate)
			case "shutdown", "cancel":
				ctx := context.Background()
				if tt.act == "cancel" {
					ctx = canceled()
				}

				stop(ctx)
				require.Eventually(t, func() bool { return status().Dropped.Overflow == 1 }, wait, time.Millisecond)
				close(gate)
			case "reload":
				applied := make(chan error, 1)

				go func() {
					_, applyErr := disp.Apply(context.Background(), []events.ExporterDef{
						storeDef(
							"a",
							"v2",
							&nopExporter{},
							events.Pipeline{Overflow: tt.policy, BlockTimeout: timeout},
						),
					})
					applied <- applyErr
				}()

				require.Eventually(t, func() bool { return status().Dropped.Overflow == 1 }, wait, time.Millisecond)
				close(gate)
				require.NoError(t, <-applied)
			default:
				require.Eventually(t, func() bool { return status().Dropped.Overflow == 1 }, wait, time.Millisecond)
				close(gate)
			}

			if tt.act != "shutdown" && tt.act != "cancel" {
				stop(bounded(t))
			}

			<-shutdown

			got := status()
			if tt.act == "cancel" {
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
			assert.Equal(
				t,
				got.Handed,
				got.Exported+got.Dropped.Total()+got.Queued,
				"delivered plus dropped is offered",
			)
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
		BatchSize: 8, HandoffSize: 16, After: tim.after, Now: tim.now, NewManager: shortWaitManager,
	})
	require.NoError(t, disp.Start(context.Background()))

	pipe := events.Pipeline{Overflow: bootstrap.OverflowBlock, BlockTimeout: time.Hour}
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
