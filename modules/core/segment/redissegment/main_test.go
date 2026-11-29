package redissegment_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// callStep is the step of the stepping clock: every read of the clock is at least this much after the previous one.
const callStep = time.Millisecond

func TestMain(m *testing.M) {
	clocktest.FreezeStepping(callStep)

	code := m.Run()

	// the goroutines of a Close or Shutdown that just returned may still be ending, so wait for them (bounded)
	owned := func(stack string) bool { return ownedFrame(stack) != "" }

	if left := leakwait.Wait(leakwait.Bound, owned); len(left) > 0 {
		fmt.Fprintln(os.Stderr, "goroutine leak: code of the provider is still running after", leakwait.Bound)

		for _, stack := range left {
			fmt.Fprintln(os.Stderr, stack+"\n")
		}

		code = 1
	}

	os.Exit(code)
}

// ownedFrame returns the first frame of the goroutine that runs code of the package, test files excluded, or "".
func ownedFrame(goroutine string) string {
	for line := range strings.SplitSeq(goroutine, "\n") {
		if strings.Contains(line, "/segment/redissegment/") && strings.Contains(line, ".go:") &&
			!strings.Contains(line, "_test.go") {
			return strings.TrimSpace(line)
		}
	}

	return ""
}
