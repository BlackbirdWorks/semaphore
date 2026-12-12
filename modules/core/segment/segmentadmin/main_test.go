package segmentadmin_test

import (
	"fmt"
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	// Close of a client returns before the goroutines of the client ended, so wait for them (bounded).
	for _, lib := range []string{"valkey-go", "go-redis"} {
		if left := leakwait.Wait(leakwait.Bound, leakwait.Contains(lib, "segmentadmin.StartKeeper")); len(left) > 0 {
			_, _ = fmt.Fprintln(os.Stderr, "goroutine leak: a client of", lib, "is still running after", leakwait.Bound)

			for _, stack := range left {
				_, _ = fmt.Fprintln(os.Stderr, stack+"\n")
			}

			code = 1
		}
	}

	os.Exit(code)
}
