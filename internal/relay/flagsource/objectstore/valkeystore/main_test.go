package valkeystore_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock: the TLS stub signs its certificates with it. It then fails the run when a goroutine of the
// store or of a valkey-go client is still running after the tests (Close of a client returns before its goroutines
// ended, so the check waits for them, bounded).
func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the store or a client of valkey-go",
		leakwait.Contains("valkey-go", "/objectstore/valkeystore.")))
}
