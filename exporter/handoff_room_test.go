package exporter_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// stepExporter exports one batch for each token it is given and records the keys in the order it saw them.
type stepExporter struct {
	tokens  chan struct{}
	entered chan struct{}
	keys    []string
	mu      sync.Mutex
}

// fakeClock is an injected clock whose timers fire when the test moves it; it counts the timers that are live.
type fakeClock struct {
	pending map[int]fakeTimer
	armed   chan time.Duration
	at      time.Time
	mu      sync.Mutex
	next    int
}

type fakeTimer struct {
	due time.Time
	ch  chan time.Time
}

func (*stepExporter) IsBulk() bool { return true }

func (s *stepExporter) Export(ctx context.Context, batch []exporter.ExportableEvent) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}

	select {
	case <-s.tokens:
	case <-ctx.Done():
		return fmt.Errorf("step export: %w", ctx.Err())
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, event := range batch {
		s.keys = append(s.keys, event.GetKey())
	}

	return nil
}

func (s *stepExporter) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.keys)
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.at
}

func (c *fakeClock) after(wait time.Duration) (<-chan time.Time, func()) {
	c.mu.Lock()
	id := c.next
	c.next++
	timer := fakeTimer{due: c.at.Add(wait), ch: make(chan time.Time, 1)}
	c.pending[id] = timer
	c.mu.Unlock()

	c.armed <- wait

	return timer.ch, func() {
		c.mu.Lock()
		defer c.mu.Unlock()

		delete(c.pending, id)
	}
}

func (c *fakeClock) live() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.pending)
}

func (c *fakeClock) advanceTo(moment time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.at = moment

	for id, timer := range c.pending {
		if !timer.due.After(moment) {
			timer.ch <- moment

			delete(c.pending, id)
		}
	}
}

// TestManager_HandoffRoomForOneEventGoesToTheOldestWaiter: three events wait (offered at 0, 4 and 9 s, timeout 10 s)
// in a full store. The one offered at 0 s is given up at 10 s. At 12 s the store gets room for exactly one event: the
// oldest event that still waits (offered at 4 s) takes it, and the one offered at 9 s keeps waiting until 19 s.
func TestManager_HandoffRoomForOneEventGoesToTheOldestWaiter(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{at: start, pending: map[int]fakeTimer{}, armed: make(chan time.Duration, 16)}
	step := &stepExporter{tokens: make(chan struct{}, 8), entered: make(chan struct{}, 8)}

	var (
		mu    sync.Mutex
		given []time.Time
	)

	mgr := exporter.NewManager[exporter.ExportableEvent]([]exporter.Config{{
		Exporter: step, FlushInterval: time.Hour, MaxEventInMemory: 1, MaxQueuedEvents: 2, MaxBytes: -1,
		Now: nil, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
	}}, 0, nil, exporter.WithFlushWaitBudget(time.Nanosecond))

	setter, ok := mgr.(waiter)
	require.True(t, ok, "the engine manager takes a wait")
	setter.SetHandoffWait(&exporter.HandoffWait{
		Begin: func() exporter.HandoffBudget {
			return exporter.HandoffBudget{
				Now:   clk.now,
				After: clk.after,
				Deadlines: []time.Time{
					start.Add(10 * time.Second),
					start.Add(14 * time.Second),
					start.Add(19 * time.Second),
				},
			}
		},
		Dropped: func(count uint64) {
			mu.Lock()
			defer mu.Unlock()

			for range count {
				given = append(given, clk.now())
			}
		},
	})
	mgr.Start()

	// two events fill the store; the exporter holds the flush of the first one alone
	mgr.QueueEvents([]exporter.ExportableEvent{bytesEvent("a")})

	select {
	case <-step.entered:
	case <-time.After(20 * time.Second):
		require.Fail(t, "the exporter did not take the first flush")
	}

	mgr.QueueEvents([]exporter.ExportableEvent{bytesEvent("b")})

	done := make(chan struct{})

	go func() {
		mgr.QueueEvents([]exporter.ExportableEvent{bytesEvent("e0"), bytesEvent("e4"), bytesEvent("e9")})
		close(done)
	}()

	expectArmed := func(want time.Duration) {
		t.Helper()

		select {
		case got := <-clk.armed:
			assert.Equal(t, want, got)
		case <-time.After(20 * time.Second):
			require.Fail(t, "no timer armed")
		}
	}

	expectArmed(10 * time.Second)
	clk.advanceTo(start.Add(10 * time.Second))
	expectArmed(4 * time.Second)
	assert.Equal(t, 1, clk.live(), "one timer waits for the next deadline")

	clk.advanceTo(start.Add(12 * time.Second))

	// room for exactly one event: the first flush ends; the second one is held
	step.tokens <- struct{}{}

	expectArmed(7 * time.Second)
	assert.Equal(t, 1, clk.live(), "the timer of the old deadline was stopped")

	clk.advanceTo(start.Add(19 * time.Second))

	select {
	case <-done:
	case <-time.After(20 * time.Second):
		require.Fail(t, "the hand-off did not end at the last deadline")
	}

	assert.Zero(t, clk.live(), "no timer is left when the hand-off is over")

	step.tokens <- struct{}{}

	step.tokens <- struct{}{}

	require.NoError(t, mgr.Stop(context.Background()))

	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, []time.Time{start.Add(10 * time.Second), start.Add(19 * time.Second)}, given,
		"e0 is given up at 10 s and e9 at 19 s")
	assert.Equal(t, []string{"a", "b", "e4"}, step.seen(), "e4 took the room, e0 and e9 were never admitted")
	assert.Zero(t, mgr.DroppedEvents(), "the store dropped nothing")
	assert.Equal(t, 5, len(step.seen())+len(given), "exported plus given up is what was handed")
}
