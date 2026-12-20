package configsync_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// concurrentCallers is how many requests of one flag set ask for a check together.
const concurrentCallers = 100

// scopedRefresher records the flag sets it was asked to check. A flag set in fail answers with an error, and one in
// hold waits for release first.
type scopedRefresher struct {
	asked    map[string]int
	fail     map[string]bool
	hold     map[string]chan struct{}
	entered  chan string
	release  chan struct{}
	failures error
	mu       sync.Mutex
}

func newScopedRefresher() *scopedRefresher {
	return &scopedRefresher{
		asked: map[string]int{}, fail: map[string]bool{}, hold: map[string]chan struct{}{},
		entered: make(chan string, concurrentCallers), release: make(chan struct{}), failures: service.ErrNotPolling,
	}
}

func (*scopedRefresher) Refresh(context.Context) (service.RefreshOutcome, error) {
	return service.RefreshOutcome{}, nil
}

func (s *scopedRefresher) RefreshFlagSet(ctx context.Context, flagSet string) (service.RefreshOutcome, error) {
	s.mu.Lock()
	s.asked[flagSet]++
	held := s.hold[flagSet] != nil
	failing := s.fail[flagSet]
	s.mu.Unlock()

	s.entered <- flagSet

	if held {
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	}

	if failing {
		return service.RefreshOutcome{}, s.failures
	}

	return service.RefreshOutcome{}, nil
}

func (s *scopedRefresher) count(flagSet string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.asked[flagSet]
}

// gateOutcome is what a script of calls saw.
type gateOutcome struct {
	asked map[string]int
	// results are the answers of CheckNow, in the order the script gives them.
	results []bool
	// waits are the slot timers that the gate armed.
	waits []time.Duration
}

func (o *gateOutcome) timers(slots *timers) {
	for {
		select {
		case d := <-slots.armed:
			o.waits = append(o.waits, d)
		default:
			return
		}
	}
}

// CheckNow gives each flag set its own slot: a check of one flag set does not delay the check of another, the next
// check of the first waits for its interval, and many requests of one flag set share one check. Every row has its own
// gate, clock and timers, so the rows run in parallel.
func TestGate_CheckNow_FlagSets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		script func(t *testing.T, gate *configsync.Gate, refresher *scopedRefresher, slots *timers) gateOutcome
		want   gateOutcome
	}{
		{
			name: "each flag set has its own slot",
			script: func(t *testing.T, gate *configsync.Gate, refresher *scopedRefresher, slots *timers) gateOutcome {
				t.Helper()

				var out gateOutcome

				for _, name := range []string{"a", "b", "@public"} {
					out.results = append(out.results, gate.CheckNow(t.Context(), refresher, name))
				}

				out.timers(slots)

				return out
			},
			want: gateOutcome{asked: map[string]int{"a": 1, "b": 1, "@public": 1}, results: []bool{true, true, true}},
		},
		{
			name: "the second check of a flag set waits for its own interval",
			script: func(t *testing.T, gate *configsync.Gate, refresher *scopedRefresher, slots *timers) gateOutcome {
				t.Helper()

				var out gateOutcome

				out.results = append(out.results, gate.CheckNow(t.Context(), refresher, "a"))

				done := make(chan bool, 1)

				go func() { done <- gate.CheckNow(t.Context(), refresher, "a") }()

				out.waits = append(out.waits, <-slots.armed)
				slots.fire()

				out.results = append(out.results, <-done)

				return out
			},
			want: gateOutcome{
				asked: map[string]int{"a": 2}, results: []bool{true, true}, waits: []time.Duration{time.Second},
			},
		},
		{
			name: "many requests of one flag set share one check",
			script: func(t *testing.T, gate *configsync.Gate, refresher *scopedRefresher, slots *timers) gateOutcome {
				t.Helper()

				var out gateOutcome

				out.results = append(out.results, gate.CheckNow(t.Context(), refresher, "a"))

				results := make(chan bool, concurrentCallers)

				var callers sync.WaitGroup

				for range concurrentCallers {
					callers.Go(func() { results <- gate.CheckNow(t.Context(), refresher, "a") })
				}

				// every request waits for the one slot: a timer each
				for range concurrentCallers {
					out.waits = append(out.waits, <-slots.armed)
				}

				slots.fire()
				callers.Wait()
				close(results)

				for ok := range results {
					out.results = append(out.results, ok)
				}

				return out
			},
			want: gateOutcome{
				asked:   map[string]int{"a": 2},
				results: slices.Repeat([]bool{true}, concurrentCallers+1),
				waits:   slices.Repeat([]time.Duration{time.Second}, concurrentCallers),
			},
		},
		{
			name: "a failing flag set does not hold another",
			script: func(t *testing.T, gate *configsync.Gate, refresher *scopedRefresher, _ *timers) gateOutcome {
				t.Helper()

				var out gateOutcome

				refresher.fail["a"] = true
				refresher.hold["a"] = make(chan struct{})

				failed := make(chan bool, 1)

				go func() { failed <- gate.CheckNow(t.Context(), refresher, "a") }()

				assert.Equal(t, "a", <-refresher.entered, "the check of a is in flight")

				out.results = append(out.results, gate.CheckNow(t.Context(), refresher, "b"))

				close(refresher.release)

				out.results = append(out.results, <-failed)

				return out
			},
			want: gateOutcome{asked: map[string]int{"a": 1, "b": 1}, results: []bool{true, false}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var clk manualClock

			slots := newTimers()
			gate := newGate(t, &clk, slots)
			refresher := newScopedRefresher()

			got := tt.script(t, gate, refresher, slots)
			got.asked = map[string]int{}

			for name := range tt.want.asked {
				got.asked[name] = refresher.count(name)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}
