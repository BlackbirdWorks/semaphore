package mongoexporter_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock: an exporter without its own clock reads clock.Now. It then fails the run when a goroutine
// of the exporter or of the MongoDB driver is still running after the tests (a closed client ends its goroutines in
// the background, so the check waits for them, bounded).
func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the exporter or of the MongoDB driver",
		leakwait.Contains("/exporter/mongoexporter.", "go.mongodb.org/mongo-driver")))
}
