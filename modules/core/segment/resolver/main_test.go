package resolver_test

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	// the goroutines of a Close or Shutdown that just returned may still be ending, so wait for them (bounded)
	owned := func(stack string) bool { return ownedFrame(stack) != "" }

	if left := leakwait.Wait(leakwait.Bound, owned); len(left) > 0 {
		_, _ = fmt.Fprintln(os.Stderr, "goroutine leak: code of the resolver is still running after", leakwait.Bound)

		for _, stack := range left {
			_, _ = fmt.Fprintln(os.Stderr, stack+"\n")
		}

		code = 1
	}

	os.Exit(code)
}

// ownedFrame returns the first frame of the goroutine that runs code of the package, test files excluded, or "".
func ownedFrame(goroutine string) string {
	for line := range strings.SplitSeq(goroutine, "\n") {
		if strings.Contains(line, "/segment/resolver/") && strings.Contains(line, ".go:") &&
			!strings.Contains(line, "_test.go") && !strings.Contains(line, "/resolver/segmenttest") {
			return strings.TrimSpace(line)
		}
	}

	return ""
}
