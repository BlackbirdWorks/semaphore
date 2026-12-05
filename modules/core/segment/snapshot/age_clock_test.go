package snapshot_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The age of a snapshot is elapsed time: the system clock set back an hour while five seconds pass gives five seconds.
func TestStatus_AgeIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		holder, _ := loaded(t, "a")

		control.StepWall(-time.Hour)
		control.StepElapsed(5 * time.Second)

		assert.Equal(t, 5*time.Second, holder.Status().Age)
	})
}
