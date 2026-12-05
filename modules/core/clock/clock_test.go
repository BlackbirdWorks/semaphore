package clock_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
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
