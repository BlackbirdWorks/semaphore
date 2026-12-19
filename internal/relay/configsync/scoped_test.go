package configsync_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// concurrentCallers is how many requests of one flag set ask for a check together.
const concurrentCallers = 100

// scopedRefresher records the flag sets it was asked to check. A flag set in fail answers with an error, and one in
// hold waits for release first.
type scopedRefresher struct {
	mu       sync.Mutex
	asked    map[string]int
	fail     map[string]bool
	hold     map[string]chan struct{}
	entered  chan string
	release  chan struct{}
	failures error
}

func newScopedRefresher() *scopedRefresher {
	return &scopedRefresher{
		asked: map[string]int{}, fail: map[string]bool{}, hold: map[string]chan struct{}{},
		entered: make(chan string, concurrentCallers), release: make(chan struct{}), failures: service.ErrNotPolling,
	}
}

func (s *scopedRefresher) Refresh(context.Context) (service.RefreshOutcome, error) {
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

// Each flag set has its own slot: a check of one flag set does not delay the check of another, and the next check of
// the first still waits for its interval.
func TestGate_CheckNow_EachFlagSetHasItsOwnSlot(t *testing.T) {
	t.Parallel()

	var clk manualClock

	slots := newTimers()
	gate := newGate(t, &clk, slots)
	refresher := newScopedRefresher()

	assert.True(t, gate.CheckNow(t.Context(), refresher, "a"))
	assert.True(t, gate.CheckNow(t.Context(), refresher, "b"))
	assert.True(t, gate.CheckNow(t.Context(), refresher, "@public"))
	assert.Empty(t, slots.armed, "no flag set waited for another one")
	assert.Equal(t, 1, refresher.count("a"))
	assert.Equal(t, 1, refresher.count("b"))
	assert.Equal(t, 1, refresher.count("@public"))

	// the second check of a flag set waits for its own interval
	done := make(chan bool, 1)

	go func() { done <- gate.CheckNow(t.Context(), refresher, "a") }()

	assert.Equal(t, time.Second, <-slots.armed)
	slots.fire()
	assert.True(t, <-done)
	assert.Equal(t, 2, refresher.count("a"))
	assert.Equal(t, 1, refresher.count("b"))
}

// Many requests of one flag set cause one check of it in the interval, and none of another flag set.
func TestGate_CheckNow_ManyRequestsOfOneFlagSetShareOneCheck(t *testing.T) {
	t.Parallel()

	var clk manualClock

	slots := newTimers()
	gate := newGate(t, &clk, slots)
	refresher := newScopedRefresher()

	require.True(t, gate.CheckNow(t.Context(), refresher, "a"))

	results := make(chan bool, concurrentCallers)

	var callers sync.WaitGroup

	for range concurrentCallers {
		callers.Go(func() { results <- gate.CheckNow(t.Context(), refresher, "a") })
	}

	// every request waits for the one slot: a timer each
	for range concurrentCallers {
		assert.Equal(t, time.Second, <-slots.armed)
	}

	slots.fire()
	callers.Wait()
	close(results)

	for ok := range results {
		assert.True(t, ok)
	}

	assert.Equal(t, 2, refresher.count("a"), "the first check and one more for all the requests")
	assert.Equal(t, 0, refresher.count("b"))
}

// A flag set whose sources fail or hang neither delays nor fails the request of another flag set.
func TestGate_CheckNow_AFailingFlagSetDoesNotHoldAnother(t *testing.T) {
	t.Parallel()

	var clk manualClock

	gate := newGate(t, &clk, newTimers())
	refresher := newScopedRefresher()
	refresher.fail["a"] = true
	refresher.hold["a"] = make(chan struct{})

	failed := make(chan bool, 1)

	go func() { failed <- gate.CheckNow(t.Context(), refresher, "a") }()

	assert.Equal(t, "a", <-refresher.entered, "the check of a is in flight")
	assert.True(t, gate.CheckNow(t.Context(), refresher, "b"), "b is answered while a hangs")

	close(refresher.release)
	assert.False(t, <-failed, "a failed check is reported to its own request")
}
