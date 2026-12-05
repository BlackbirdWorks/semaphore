package flagruntime_test

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The duration of a reload round, in its log line, is elapsed time: the system clock set back an hour during the round
// while five seconds pass gives 5s.
func TestReloadRound_DurationIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		var out bytes.Buffer

		logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
		rig := newRigLogger(t, logger, flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
			control.StepWall(-time.Hour)
			control.StepElapsed(5 * time.Second)

			return nil
		}})
		rig.start()
		rig.feed(content(1, simpleObjs(t, 1)))

		assert.Contains(t, out.String(), "duration=5s")
	})
}
