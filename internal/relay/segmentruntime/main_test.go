package segmentruntime_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock once for the whole package: evaluations read clock.Now, and the flags of the tests are
// checked against clocktest.Instant.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
