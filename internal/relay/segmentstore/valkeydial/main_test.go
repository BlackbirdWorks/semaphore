package valkeydial_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain fails the run when a goroutine of the code under test, or of a client of valkey-go, outlives it.
func TestMain(m *testing.M) {
	code := m.Run()

	os.Exit(
		leakwait.Finish(
			os.Stderr,
			leakwait.Bound,
			code,
			"a client of valkey-go",
			leakwait.Contains("valkey-go", "/segmentstore/valkeydial."),
		),
	)
}
