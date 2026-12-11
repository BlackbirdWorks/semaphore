package api_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock once for the whole package: the product code under test stamps events and
// dates with clock.Now, and the fixtures are built relative to clocktest.Instant. It then fails the run when a
// goroutine of the package is still running after the tests: the server ends the ones it starts before Start returns.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	// the product frames are named api.(...), the test frames api_test.(...)
	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the api package",
		leakwait.Contains("/internal/relay/api.")))
}
