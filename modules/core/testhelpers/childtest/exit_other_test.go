//go:build !linux

package childtest_test

import (
	"testing"
)

// exitGroupExists tells that the system has the raw exit_group call that ends the process at once.
const exitGroupExists = false

// exitGroup cannot end the process the way Linux does: the body skips, with the reason.
func exitGroup(tb testing.TB) {
	tb.Helper()
	tb.Skip("a raw exit_group call exists on Linux only")
}
