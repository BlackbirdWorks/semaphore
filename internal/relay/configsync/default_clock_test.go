package configsync_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The slot of the next check of a gate with no clock of its own is elapsed time: a system clock that is set back an
// hour does not push the slot an hour away, and the minimum interval that passes opens it.
func TestGate_DefaultClockSlotFollowsElapsedTime(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		gate := startGate(t, configsync.NewGate())

		var refresher countingRefresher

		require.True(t, gate.CheckNow(t.Context(), &refresher, ""))

		control.StepWall(-time.Hour)
		control.StepElapsed(configsync.MinInterval)

		assert.True(t, gate.CheckNow(t.Context(), &refresher, ""), "the second slot is open at once")
		assert.Equal(t, int64(2), refresher.calls.Load())
	})
}
