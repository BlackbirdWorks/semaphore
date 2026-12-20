//go:build !docker

package events_test

import (
	"cmp"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// armedAt says whether a timer is waiting for the instant that is offset after the start of the clock.
func (d *dueTimers) armedAt(start time.Time, offset time.Duration) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, timer := range d.pending {
		if timer.due.Equal(start.Add(offset)) {
			return true
		}
	}

	return false
}

// live is the number of timers that are armed and neither fired nor stopped.
func (d *dueTimers) live() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return len(d.pending)
}

// deadlineStep is one move of the clock of the block deadline test.
type deadlineStep struct {
	// at is the time on the clock, from the offer of the first event, the clock moves to
	at time.Duration
	// armed is the instant a timer waits for before the clock moves (zero: at)
	armed       time.Duration
	wantBlocked uint64
	// release opens the gate (the exporter acknowledges) after the step
	release bool
}

// runDeadlineSteps moves the clock through the steps, and reports whether one of them opened the gate.
func runDeadlineSteps(t *testing.T, rig *deadlineRig, steps []deadlineStep) bool {
	t.Helper()

	released := false

	for _, move := range steps {
		// the timer of the next deadline waits before the clock moves to it
		require.Eventually(t, func() bool { return rig.tim.armedAt(rig.start, cmp.Or(move.armed, move.at)) }, wait,
			time.Millisecond, "a timer for %s", move.at)

		rig.tim.advance(move.at - rig.clock)
		rig.clock = move.at

		require.Eventually(t, func() bool { return rig.status().Dropped.BlockTimeout == move.wantBlocked }, wait,
			time.Millisecond, "blocked at %s", move.at)

		if move.release {
			close(rig.gate)

			released = true
		}
	}

	return released
}

// deadlineRig is the clock and the gate of one row of the block deadline test.
type deadlineRig struct {
	tim    *dueTimers
	gate   chan struct{}
	status func() events.ExporterStatus
	start  time.Time
	clock  time.Duration
}

// TestDispatcher_BlockDeadlineIsPerEvent: every event waits for room in the store until one block timeout after IT
// was offered, also when it shares a batch with older events and when it first waited in the hand-off queue.
func TestDispatcher_BlockDeadlineIsPerEvent(t *testing.T) {
	t.Parallel()

	const timeout = 10 * time.Second

	tests := []struct {
		name string
		// offers are the times the events after the first three are offered; the third waits for room in the
		// store from time zero (the head), the others wait in the hand-off behind it
		offers []time.Duration
		// steps move the clock, in order
		steps []deadlineStep
		// never are instants no timer may ever wait for: an event given a deadline that is not its own
		never        []time.Duration
		wantExported uint64
		wantBlocked  uint64
	}{
		{
			name:   "two events offered nine seconds apart share a batch and drop at their own times",
			offers: []time.Duration{time.Second, 9 * time.Second},
			steps: []deadlineStep{
				{at: 10 * time.Second, wantBlocked: 1},
				{at: 11 * time.Second, wantBlocked: 2},
				{at: 19 * time.Second, wantBlocked: 3},
			},
			never:        []time.Duration{20 * time.Second},
			wantExported: 2, wantBlocked: 3,
		},
		{
			name:   "the later event is admitted when room appears before its deadline",
			offers: []time.Duration{time.Second, 9 * time.Second},
			steps: []deadlineStep{
				{at: 10 * time.Second, wantBlocked: 1},
				{at: 11 * time.Second, wantBlocked: 2},
				{at: 15 * time.Second, armed: 19 * time.Second, wantBlocked: 2, release: true},
			},
			wantExported: 3, wantBlocked: 2,
		},
		{
			name: "a batch of five with staggered deadlines drops one by one and admits the rest",
			offers: []time.Duration{
				time.Second, 3 * time.Second, 5 * time.Second, 7 * time.Second, 9 * time.Second,
			},
			steps: []deadlineStep{
				{at: 10 * time.Second, wantBlocked: 1},
				{at: 11 * time.Second, wantBlocked: 2},
				{at: 13 * time.Second, wantBlocked: 3, release: true},
			},
			wantExported: 5, wantBlocked: 3,
		},
		{
			name:   "a batch of five where room never comes drops every event at its own time",
			offers: []time.Duration{0, 2 * time.Second, 4 * time.Second, 6 * time.Second, 8 * time.Second},
			steps: []deadlineStep{
				{at: 10 * time.Second, wantBlocked: 2},
				{at: 12 * time.Second, wantBlocked: 3},
				{at: 14 * time.Second, wantBlocked: 4},
				{at: 16 * time.Second, wantBlocked: 5},
				{at: 18 * time.Second, wantBlocked: 6},
			},
			wantExported: 2, wantBlocked: 6,
		},
		{
			name:   "an event that waited in the hand-off queue gets only the rest of its timeout at the store",
			offers: []time.Duration{4 * time.Second},
			steps: []deadlineStep{
				{at: 10 * time.Second, wantBlocked: 1},
				{at: 14 * time.Second, wantBlocked: 2},
			},
			never:        []time.Duration{20 * time.Second},
			wantExported: 2, wantBlocked: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newDueTimers()
			start := tim.now()
			gate := newGate(t)
			held := &gatedExporter{gate: gate, entered: make(chan struct{})}

			disp := newDispatcher(t, &events.DispatcherConfig{
				BatchSize: 8, HandoffSize: 16, After: tim.after, Now: tim.now, NewManager: shortWaitManager(),
			})
			require.NoError(t, disp.Start(context.Background()))

			_, err := disp.Apply(context.Background(), []events.ExporterDef{
				storeDef("a", "v1", held, &events.Pipeline{Overflow: bootstrap.OverflowBlock, BlockTimeout: timeout}),
			})
			require.NoError(t, err)

			status := func() events.ExporterStatus { return statusOf(t, new(disp.Status()), "a") }
			offered := 0

			offer := func() {
				require.True(t, disp.Collect(ev(offered)))
				offered++

				require.Eventually(t, func() bool { return status().Handed == uint64(offered) }, wait, time.Millisecond)
			}

			for range 3 {
				offer()

				if offered == 1 {
					await(t, held.entered, "the exporter to hold the first flush")
				}
			}

			// the head waits for room in the store from time zero
			require.Eventually(t, func() bool { return tim.armedAt(start, timeout) }, wait, time.Millisecond)

			// the others are offered at their times, all before the head is given up
			clock := time.Duration(0)

			for _, at := range tt.offers {
				tim.advance(at - clock)
				clock = at

				offer()
			}

			rig := &deadlineRig{tim: tim, start: start, clock: clock, gate: gate, status: status}
			released := runDeadlineSteps(t, rig, tt.steps)

			for _, instant := range tt.never {
				assert.False(t, tim.armedAt(start, instant), "no timer for %s", instant)
			}

			if !released {
				close(gate)
			}

			// the exporter takes every event that was kept before the shutdown, which would offer what still waits
			require.Eventually(t, func() bool { return held.exported.Load() == tt.wantExported }, wait,
				time.Millisecond)

			// every timer that was armed is stopped or fired once the batch is handled
			require.Eventually(t, func() bool { return tim.live() == 0 }, wait, time.Millisecond, "live timers")

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := status()

			assert.Equal(t, tt.wantExported, held.exported.Load())
			assert.Equal(t, tt.wantBlocked, got.Dropped.BlockTimeout)
			assert.Zero(t, got.Dropped.Overflow)
			assert.Equal(t, uint64(offered), got.Handed)
			assert.Equal(t, got.Handed, got.Exported+got.Dropped.Total()+got.Queued,
				"delivered plus dropped is offered")
		})
	}
}

// TestDispatcher_BlockWithManagerThatCannotWaitSaysSo: a manager that cannot wait for room (a custom one) makes the
// block policy drop when its store is full; the relay says so once, for that exporter, and only for the block policy.
func TestDispatcher_BlockWithManagerThatCannotWaitSaysSo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		policy   string
		wantWarn bool
	}{
		{name: "block warns", policy: bootstrap.OverflowBlock, wantWarn: true},
		{name: "dropNewest is silent", policy: bootstrap.OverflowDropNewest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec, lines := newLogRecorder()
			newManager, _ := tapped()

			disp := newDispatcher(t, &events.DispatcherConfig{
				Logger: slog.New(rec), NewManager: newManager,
			})
			require.NoError(t, disp.Start(context.Background()))

			_, err := disp.Apply(context.Background(), []events.ExporterDef{
				storeDef("a", "v1", &nopExporter{}, &events.Pipeline{Overflow: tt.policy, BlockTimeout: time.Second}),
			})
			require.NoError(t, err)

			warned := 0

			for _, line := range lines() {
				if strings.HasPrefix(line, "WARN the manager of the exporter cannot wait for room") &&
					strings.Contains(line, "exporter=a") {
					warned++
				}
			}

			assert.Equal(t, map[bool]int{true: 1, false: 0}[tt.wantWarn], warned)
		})
	}
}
