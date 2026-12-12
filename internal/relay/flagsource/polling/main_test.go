package polling_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock, and with the docker tag starts the shared emulator (see run_test.go and run_docker_test.go).
// It then fails the run when a goroutine of the package is still running after the tests: a source ends the loops it
// starts before Run returns (the product frames are named polling.(...), the test frames polling_test.(...)).
func TestMain(m *testing.M) {
	code := run(m)

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the polling package",
		leakwait.Contains("/flagsource/polling.")))
}
