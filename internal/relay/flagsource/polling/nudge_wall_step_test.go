package polling_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The floor between two nudges is elapsed time: the system clock set back an hour while the floor passes does not
// hold the place back for an hour.
func TestSource_Nudge_FloorIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		sched := newWaitScheduler()
		store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
		failing(store, true)

		src := newSource(t, store, func(c *polling.Config) {
			c.Scheduler, c.DisableJitter, c.PollInterval = sched, true, nudgeInterval
		})

		run := start(t, src)

		assert.Equal(t, 2*nudgeInterval, <-sched.waits)

		require.True(t, src.Nudge())
		assert.Equal(t, 4*nudgeInterval, <-sched.waits)

		assert.False(t, src.Nudge(), "inside the floor")

		control.StepWall(-time.Hour)
		control.StepElapsed(time.Second)

		require.True(t, src.Nudge(), "the floor passed on the elapsed clock")
		assert.Equal(t, 8*nudgeInterval, <-sched.waits)

		run.stop(t)
	})
}
