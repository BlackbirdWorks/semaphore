package exporter_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// waiter is the setter of the wait of the hand-off, reached by the owner through a type assertion.
type waiter interface{ SetHandoffWait(*exporter.HandoffWait) }

func fullStoreManager(
	t *testing.T, wait *exporter.HandoffWait,
) (exporter.Manager[exporter.ExportableEvent], *heldExporter) {
	t.Helper()

	held := &heldExporter{release: make(chan struct{})}
	mgr := exporter.NewManager[exporter.ExportableEvent]([]exporter.Config{{
		Exporter: held, FlushInterval: time.Hour, MaxEventInMemory: 1, MaxQueuedEvents: 2, MaxBytes: -1,
		Now: nil, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
	}}, 0, nil, exporter.WithFlushWaitBudget(time.Nanosecond))

	setter, ok := mgr.(waiter)
	require.True(t, ok, "the engine manager takes a wait")
	setter.SetHandoffWait(wait)
	mgr.Start()

	mgr.QueueEvents([]exporter.ExportableEvent{bytesEvent(firstFlagKey), bytesEvent(firstFlagKey)})

	return mgr, held
}

// TestManager_HandoffWithoutDeadlinesDoesNotWait: a budget that does not carry one deadline for each event (the owner
// has none yet) never makes the hand-off wait: what does not fit goes through the drop policy of the store at once.
func TestManager_HandoffWithoutDeadlinesDoesNotWait(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		budget exporter.HandoffBudget
	}{
		{name: "empty budget"},
		{name: "fewer deadlines than events", budget: exporter.HandoffBudget{Deadlines: make([]time.Time, 1)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mgr, held := fullStoreManager(t, &exporter.HandoffWait{
				Begin:   func() exporter.HandoffBudget { return tt.budget },
				Dropped: func(uint64) { assert.Fail(t, "the owner counts nothing: the manager did not wait") },
			})

			done := make(chan struct{})

			go func() {
				mgr.QueueEvents([]exporter.ExportableEvent{
					bytesEvent(firstFlagKey), bytesEvent(firstFlagKey), bytesEvent(firstFlagKey),
				})
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(20 * time.Second):
				require.Fail(t, "the hand-off waited without a deadline")
			}

			assert.Equal(t, int64(3), mgr.DroppedEvents(), "the store dropped what did not fit")

			close(held.release)
			require.NoError(t, mgr.Stop(context.Background()))
		})
	}
}

// TestManager_HandoffGivesUpEachEventAtItsOwnDeadline: when the first deadline passes only the events whose own
// deadline passed are given up; the others keep waiting for room, and take it when it comes.
func TestManager_HandoffGivesUpEachEventAtItsOwnDeadline(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	var (
		mu      sync.Mutex
		now     = start
		given   []uint64
		timers  = make(chan chan time.Time, 8)
		waits   = make(chan time.Duration, 8)
		offered = []time.Duration{time.Second, 3 * time.Second, 5 * time.Second}
	)

	clockNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()

		return now
	}

	mgr, held := fullStoreManager(t, &exporter.HandoffWait{
		Begin: func() exporter.HandoffBudget {
			deadlines := make([]time.Time, len(offered))
			for i, d := range offered {
				deadlines[i] = start.Add(d)
			}

			return exporter.HandoffBudget{
				Deadlines: deadlines, Now: clockNow,
				After: func(d time.Duration) (<-chan time.Time, func()) {
					fire := make(chan time.Time, 1)
					timers <- fire

					waits <- d

					return fire, func() {}
				},
			}
		},
		Dropped: func(count uint64) {
			mu.Lock()
			defer mu.Unlock()

			given = append(given, count)
		},
	})

	done := make(chan struct{})

	go func() {
		mgr.QueueEvents([]exporter.ExportableEvent{
			bytesEvent(firstFlagKey), bytesEvent(firstFlagKey), bytesEvent(firstFlagKey),
		})
		close(done)
	}()

	recv := func(want time.Duration) chan time.Time {
		select {
		case d := <-waits:
			assert.Equal(t, want, d, "the timer waits for the next deadline only")

			return <-timers
		case <-time.After(20 * time.Second):
			require.Fail(t, "no timer")

			return nil
		}
	}

	move := func(to time.Duration, fire chan time.Time) {
		mu.Lock()
		now = start.Add(to)
		mu.Unlock()

		fire <- start.Add(to)
	}

	move(time.Second, recv(time.Second))
	move(3*time.Second, recv(2*time.Second))

	// the third event still waits at its own deadline: room comes before it
	recv(2 * time.Second)
	close(held.release)

	select {
	case <-done:
	case <-time.After(20 * time.Second):
		require.Fail(t, "the hand-off did not end when room came")
	}

	require.NoError(t, mgr.Stop(context.Background()))

	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, []uint64{1, 1}, given, "one event given up at each of the first two deadlines")
	assert.Zero(t, mgr.DroppedEvents(), "the third event was admitted, not dropped by the store")
}
