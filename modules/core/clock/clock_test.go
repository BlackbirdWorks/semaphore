package clock_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/zonetest"
)

// The time of the clock is UTC, whatever the zone of the machine: what is stamped, printed or served from it has no
// offset of the machine.
func TestNow_IsUTC(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		now := clock.Now()
		_, offset := now.Zone()

		assert.Equal(t, time.UTC, now.Location())
		assert.Zero(t, offset)
		assert.Equal(t, "Z", now.Format("Z07:00"))
		assert.WithinDuration(t, time.Now(), now, time.Minute)
	})
}

// Elapsed time follows the monotonic reading and a date follows the wall clock: a step of the system clock moves
// the one and not the other, and an elapsed time is never negative.
func TestSince_FollowsElapsedTimeNotDates(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		start := clock.Start()
		before := clock.Now()

		control.StepWall(-time.Hour)
		control.StepElapsed(5 * time.Second)

		assert.Equal(t, 5*time.Second, clock.Since(start))
		assert.Equal(t, -time.Hour, clock.Now().Sub(before))
		assert.Equal(t, 5*time.Second, clock.Mono().Sub(clock.Mono().Add(-5*time.Second)))

		control.StepElapsed(-time.Minute)
		assert.Zero(t, clock.Since(start), "an elapsed time is never negative")
	})
}

func TestReadings_OfTheMachine(t *testing.T) {
	t.Parallel()

	assert.Equal(t, time.UTC, clock.Now().Location())

	// the same readings as the defaults, pinned again. This is the only test of the package that reads the clock or pins
	// it in this process (the others run in a process of their own), so that the write of the hooks has no reader to race
	// with.
	clock.Pin(func() time.Time { return time.Now().UTC() }, time.Now)

	start := clock.Start()

	assert.WithinDuration(t, time.Now(), clock.Mono(), time.Minute)
	assert.GreaterOrEqual(t, clock.Since(start), time.Duration(0))
	assert.False(t, start.IsZero())
}

// A mark that was never started has measured nothing: Since is 0 for it, not the time since the year 1.
func TestSince_ZeroMarkIsZero(t *testing.T) {
	t.Parallel()

	var zero clock.Mark

	assert.True(t, zero.IsZero())
	assert.Zero(t, clock.Since(zero))
}
