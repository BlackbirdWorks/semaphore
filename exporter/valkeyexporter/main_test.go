package valkeyexporter_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock (the exporter prunes and expires against clock.Now) and fails the run when a goroutine of
// the exporter or of a client of valkey-go outlives it.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the exporter or a client of valkey-go",
		leakwait.Contains("valkey-go", "/exporter/valkeyexporter.")))
}
