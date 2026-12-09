package redisadmin_test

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
	if left := leakwait.Wait(leakwait.Bound, leakwait.Contains("go-redis")); len(left) > 0 {
		_, _ = fmt.Fprintln(os.Stderr, "goroutine leak: a client of go-redis is still running after", leakwait.Bound)

		for _, stack := range left {
			_, _ = fmt.Fprintln(os.Stderr, stack+"\n")
		}

		code = 1
	}

	os.Exit(code)
}
