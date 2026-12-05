package requestclock_test

import (
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain installs a clock that advances one second at every read: a package whose evaluations read the clock more
// than once for one request sees different seconds. The package has its own tests because the clock of the others is
// frozen, which cannot tell one read from many.
func TestMain(m *testing.M) {
	clocktest.FreezeStepping(time.Second)
	m.Run()
}
