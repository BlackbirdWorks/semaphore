package segments_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock and fails the run when a goroutine of the writer or of a client of valkey-go outlives it.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the writer or a client of valkey-go",
		leakwait.Contains("valkey-go", "/sdk/v1/segments.", "segmentadmin.StartKeeper")))
}

func instant(context.Context, time.Duration) error { return nil }
