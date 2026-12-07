package flagdata_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// laterPassBound is the default bound of one pass for the poll interval of startUp: five intervals.
const laterPassBound = 5 * 24 * time.Hour

// The start deadline reaches the requests of the FIRST pass of a source and no later one: a request of the first pass
// carries the one deadline of the start (the same for every request), a request of a later pass carries its own pass
// bound instead. The source reads what is listed (list and get) in the first row, and a named key (get only) in the
// second.
func TestStartup_OnlyTheFirstPassCarriesTheDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		spec polling.SourceSpec
	}{
		{name: "a listed prefix", spec: placeOf(connA, dirSets)},
		{name: "a named key", spec: polling.SourceSpec{Connection: connA, Key: dirSets + "team.yaml"}},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				store := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))

				rig := startUp(t, map[string]*heldStore{connA: store}, []polling.SourceSpec{tcase.spec})

				first := store.deadlines()
				require.NotEmpty(t, first)

				// a listing carries the one deadline of the start; a read of an object carries its own bound too, a quarter
				// of the time left to the deadline, which comes first
				for _, deadline := range first {
					assert.True(t, deadline.Equal(begin.Add(startBound)) || deadline.Equal(begin.Add(startBound/4)),
						"the deadline of the start, or the bound of a read at the start: %s", deadline.Sub(begin))
				}

				// a later pass carries its own pass bound, counted from when that pass began (the poll interval of the
				// rig is a day, so the default bound is five of them), never the start deadline
				changed := time.Now()
				store.putAt("flags/a.yaml", flagFile(2), changed)
				time.Sleep(24 * time.Hour)
				synctest.Wait()

				over := time.Now()

				later := store.deadlines()[len(first):]
				require.NotEmpty(t, later)

				for _, deadline := range later {
					assert.NotEqual(t, begin.Add(startBound), deadline, "no start deadline after the first pass")
					assert.False(t, deadline.IsZero(), "a later pass carries its pass bound")
					assert.False(t, deadline.Before(changed), "the pass bound is counted from the pass begin")
					assert.False(t, deadline.After(over.Add(laterPassBound)), "within one pass bound of the pass begin")
				}

				rig.stop()
			})
		})
	}
}

// A poll after the start whose requests take longer than the bound of a read at the start (and less than the bound of a
// read after it) succeeds: the start context is gone.
func TestStartup_SlowPollAfterTheStartIsNotCut(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		specs := []polling.SourceSpec{placeOf(connA, dirSets)}

		rig := startUp(t, map[string]*heldStore{connA: store}, specs)
		require.True(t, rig.cons.Status().Ready)

		generation := rig.cons.Status().Generation

		// the changed file is read by requests that each take a third of the start timeout: more than the bound of a read at
		// the start (a quarter of it)
		store.putAt("flags/a.yaml", flagFile(5), time.Now())
		store.delay.Store(int64(startBound / 3))
		time.Sleep(24*time.Hour + 30*startBound)
		synctest.Wait()

		status := rig.cons.Status()
		assert.Greater(t, status.Generation, generation, "the slow poll was applied")
		assert.Empty(t, status.Incomplete)
		assert.False(t, status.StartTimedOut)

		rig.stop()
	})
}

// A start that completes early leaves nothing behind: when the deadline would have passed the status is unchanged, and
// nothing says that the start timed out.
func TestStartup_EarlyStartIsNeverATimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		rig := startUp(t, map[string]*heldStore{connA: store}, []polling.SourceSpec{placeOf(connA, dirSets)})

		require.True(t, rig.cons.Status().Ready)

		generation := rig.cons.Status().Generation

		time.Sleep(2 * startBound)
		synctest.Wait()

		status := rig.cons.Status()
		assert.True(t, status.Ready)
		assert.False(t, status.StartTimedOut)
		assert.Equal(t, generation, status.Generation)
		assert.NotContains(t, rig.logs.String(), "the start timeout is over")

		rig.stop()
	})
}

// A source that hangs is cut at exactly the start deadline, and the source that answered was served before: no time
// has passed when it is.
func TestStartup_HungSourceIsCutAtTheDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		fast := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		hung := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		hung.delay.Store(int64(time.Hour))

		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}
		rig := startUp(t, map[string]*heldStore{connA: fast, connB: hung}, specs)

		assert.Equal(t, []string{nameTeam}, rig.served(t), "the fast source was served at once")
		assert.False(t, rig.cons.Status().Ready)

		time.Sleep(startBound - time.Nanosecond)
		synctest.Wait()
		assert.False(t, rig.cons.Status().Ready, "not cut before the deadline")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		status := rig.cons.Status()
		assert.True(t, status.Ready)
		assert.True(t, status.StartTimedOut)
		assert.Equal(t, begin.Add(startBound), time.Now())
		require.Len(t, status.Incomplete, 1)
		assert.Contains(t, status.Incomplete[0].Source, connB)
		assert.Equal(t, []string{nameTeam}, rig.served(t))

		rig.stop()
	})
}

// A stop while a source hangs in its first pass is a stop: the run ends at once and nothing says that the start timed
// out.
func TestStartup_StopWhileASourceHangsIsNoStartTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hung := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		hung.delay.Store(int64(time.Hour))

		rig := startUp(t, map[string]*heldStore{connA: hung}, []polling.SourceSpec{placeOf(connA, dirSets)})
		rig.stop()

		status := rig.cons.Status()
		assert.False(t, status.Ready)
		assert.False(t, status.StartTimedOut)
		assert.Empty(t, status.Incomplete)
	})
}

// A run that was stopped never records a start timeout, even when the deadline has passed and an event waits at the
// same instant as the stop: the select of the run picks among the ready cases at random, so it is tried many times.
func TestStartup_StopWithAPendingEventAfterTheDeadlineIsNoStartTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		for range 200 {
			cons := flagdata.New(&flagdata.Config{
				Applier:       &recorder{},
				Expected:      []flagsource.Scope{downScope()},
				StartDeadline: time.Now().Add(startBound),
			})
			events := make(chan flagsource.Event, 1)

			events <- flagsource.Event{Kind: flagsource.KindPass, Waiting: []flagsource.Scope{downScope()}}

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			time.Sleep(startBound) // the deadline has passed

			require.NoError(t, cons.Run(ctx, events))

			status := cons.Status()
			require.False(t, status.StartTimedOut, "a stop is never a start timeout")
			require.False(t, status.Ready)
		}
	})
}
