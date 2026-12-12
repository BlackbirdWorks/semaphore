package kvusage_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain fails the run when a goroutine of the code under test, or of a client of valkey-go, outlives it.
func TestMain(m *testing.M) {
	code := m.Run()

	os.Exit(
		leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the engine", leakwait.Contains("/exporter/kvusage.")),
	)
}
