package requestclock_test

import (
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain installs a clock that advances one second at every read: a package whose evaluations read the clock more
// than once for one request sees different seconds. The package has its own tests because the clock of the others is
// frozen, which cannot tell one read from many.
//
// This is the one test package that keeps a stepping clock, on purpose: it counts the reads of the clock, and a
// frozen clock or one that only a test moves cannot count them.
func TestMain(m *testing.M) {
	clocktest.FreezeStepping(time.Second)
	m.Run()
}
