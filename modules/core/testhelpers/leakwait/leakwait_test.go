package leakwait_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// Each test starts a goroutine with a frame of its own, so the parallel tests do not see each other.
func markerLeak(stop <-chan struct{}, started chan<- struct{}) {
	started <- struct{}{}

	<-stop
}

func markerLate(stop <-chan struct{}, started chan<- struct{}) {
	started <- struct{}{}

	<-stop
}

func start(t *testing.T, run func(<-chan struct{}, chan<- struct{})) chan struct{} {
	t.Helper()

	stop := make(chan struct{})
	started := make(chan struct{})

	go run(stop, started)

	<-started

	return stop
}

func TestWaitReturnsLeakedStacks(t *testing.T) {
	t.Parallel()

	stop := start(t, markerLeak)
	defer close(stop)

	left := leakwait.Wait(50*time.Millisecond, leakwait.Contains("leakwait_test.markerLeak"))

	require.Len(t, left, 1)
	assert.Contains(t, left[0], "leakwait_test.markerLeak")
}

func TestWaitSeesAGoroutineThatEndsLate(t *testing.T) {
	t.Parallel()

	stop := start(t, markerLate)
	inner := leakwait.Contains("leakwait_test.markerLate")

	var once sync.Once

	// the goroutine ends after the first look, as a client does that was closed a moment ago
	match := func(stack string) bool {
		found := inner(stack)

		if found {
			once.Do(func() { close(stop) })
		}

		return found
	}

	assert.Empty(t, leakwait.Wait(leakwait.Bound, match))
}

func TestWaitReturnsNothingWhenNoGoroutineMatches(t *testing.T) {
	t.Parallel()

	assert.Empty(t, leakwait.Wait(time.Second, leakwait.Contains("no-such-frame-anywhere-xyz")))
}
