package corehttp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The age of the configuration in /info is elapsed time since the last pass: the system clock set back an hour while
// 90 seconds pass gives 90, not 0 and not a negative number clamped.
func TestInfo_AgeIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		status := relaycore.Status{FlagSources: relaycore.FlagSourcesStatus{
			Source: flagsource.Stats{LastPass: clock.Now(), LastPassAt: clock.Start()},
		}}

		control.StepWall(-time.Hour)
		control.StepElapsed(90 * time.Second)

		assert.InDelta(t, 90, infoOfStatus(t, &status).Staleness.AgeSeconds, 0.001)
	})
}
