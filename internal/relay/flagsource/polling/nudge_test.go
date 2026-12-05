package polling_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const nudgeInterval = 10 * time.Second

// nudgeClock is the clock of the nudge tests: it moves when the test says so.
type nudgeClock struct{ nanos atomic.Int64 }

func newNudgeClock() *nudgeClock {
	clock := &nudgeClock{}
	clock.nanos.Store(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).UnixNano())

	return clock
}

func (c *nudgeClock) now() time.Time { return time.Unix(0, c.nanos.Load()) }

func (c *nudgeClock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

// failing makes every listing of the store fail, or stops it.
func failing(store *memStore, on bool) {
	store.mu.Lock()
	defer store.mu.Unlock()

	store.failList = on
	store.failErr = errDown
}

// A nudge is the evidence of a change: a place that waits after a failed pass is woken by it, the pass that works
// puts the schedule back, and the one that fails again lets the backoff grow from where it was.
func TestSource_Nudge_WakesAPlaceThatBacksOff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		healthy  bool
		wantWait time.Duration
	}{
		{name: "the store is back: the interval again", healthy: true, wantWait: nudgeInterval},
		{name: "the store still fails: the backoff goes on from where it was", wantWait: 4 * nudgeInterval},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sched := newWaitScheduler()
			clock := newNudgeClock()
			store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			failing(store, true)

			src := newSource(t, store, func(c *polling.Config) {
				c.Scheduler, c.DisableJitter, c.PollInterval, c.Now = sched, true, nudgeInterval, clock.now
			})

			run := start(t, src)

			assert.Equal(t, 2*nudgeInterval, <-sched.waits, "the first pass failed")

			failing(store, !tt.healthy)

			require.True(t, src.Nudge(), "a place that waits is woken")

			assert.Equal(t, tt.wantWait, <-sched.waits)
			assert.Equal(t, uint64(1+boolToInt(!tt.healthy)), src.Stats().Failures)

			run.stop(t)
		})
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// A stream of nudges cannot defeat the backoff of a store that fails: a place that waits takes one in a second.
func TestSource_Nudge_IsBoundedWhileBackingOff(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	clock := newNudgeClock()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	failing(store, true)

	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter, c.PollInterval, c.Now = sched, true, nudgeInterval, clock.now
	})

	run := start(t, src)

	assert.Equal(t, 2*nudgeInterval, <-sched.waits)

	require.True(t, src.Nudge())
	assert.Equal(t, 4*nudgeInterval, <-sched.waits, "the pass failed again: the wait grew")

	assert.False(t, src.Nudge(), "a second nudge inside the floor is coalesced")
	assert.Equal(t, uint64(2), src.Stats().Failures, "no pass ran for it")

	clock.advance(time.Second)

	require.True(t, src.Nudge(), "after the floor a nudge is taken")
	assert.Equal(t, 8*nudgeInterval, <-sched.waits)

	run.stop(t)
}

// A nudge reads again a flag file that was missing, whatever its backoff says: the watch told that something changed.
func TestSource_Nudge_ClearsTheBackoffOfMissingFiles(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: elsewhere/a.yaml}\n"})
	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter, c.PollInterval = sched, true, nudgeInterval
	})

	run := start(t, src)

	<-sched.waits

	// pass until the store was asked for the file: the next passes are in the skip that follows
	for looks := store.headsOf("elsewhere/a.yaml"); looks == 0 || store.headsOf("elsewhere/a.yaml") == looks; {
		looks = store.headsOf("elsewhere/a.yaml")

		sched.release <- struct{}{}

		<-sched.waits
	}

	store.put("elsewhere/a.yaml", flagFile(1))
	require.Zero(t, store.getsOf("elsewhere/a.yaml"))

	require.True(t, src.Nudge())
	<-sched.waits

	assert.Positive(t, store.getsOf("elsewhere/a.yaml"), "the pass of the nudge read the file at once")

	run.stop(t)
}

// The floor between two nudges that wake a failing place doubles with each pass in a row that a nudge started and that
// failed, and goes back to a second when a pass works: a healthy stream cannot hold a revoked store at one pass a
// second for ever. The wait after a failure is the backoff of the schedule, unchanged.
func TestSource_Nudge_FloorGrowsWithFailedForcedPasses(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	clock := newNudgeClock()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	failing(store, true)

	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter, c.PollInterval, c.Now = sched, true, nudgeInterval, clock.now
		c.BackoffMax = time.Hour
	})

	run := start(t, src)

	assert.Equal(t, 2*nudgeInterval, <-sched.waits, "the first pass failed")

	// the floors after one, two and three failed passes that a nudge started: 1 s, 2 s, 4 s
	floors := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

	require.True(t, src.Nudge(), "the first nudge wakes the place")
	assert.Equal(t, 4*nudgeInterval, <-sched.waits)

	for i, floor := range floors {
		clock.advance(floor - time.Nanosecond)
		assert.False(t, src.Nudge(), "inside the floor of %s", floor)

		clock.advance(time.Nanosecond)
		require.True(t, src.Nudge(), "at the floor of %s", floor)

		wantWait := time.Duration(1<<(i+3)) * nudgeInterval
		assert.Equal(t, wantWait, <-sched.waits, "the backoff of the schedule grows as before")
	}

	// a pass that works: the floor is a second again
	failing(store, false)
	clock.advance(8 * time.Second)

	require.True(t, src.Nudge())
	assert.Equal(t, nudgeInterval, <-sched.waits, "the pass worked: the interval")

	failing(store, true)
	require.Error(t, src.Refresh(t.Context()))
	<-sched.waits

	clock.advance(8 * time.Second)

	require.True(t, src.Nudge())
	<-sched.waits

	clock.advance(time.Second)
	assert.True(t, src.Nudge(), "one failed forced pass after a success: the floor is a second")
	<-sched.waits

	run.stop(t)
}
