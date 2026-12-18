//go:build linux

package childtest_test

import (
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// exitGroupExists tells that the system has the raw exit_group call that ends the process at once.
const exitGroupExists = true

// exitGroup ends the process with status 0 and no report: the test runtime does not see it, as it does [os.Exit].
func exitGroup(tb testing.TB) {
	tb.Helper()

	_, _, errno := syscall.Syscall(syscall.SYS_EXIT_GROUP, 0, 0, 0)
	require.Failf(tb, "exit_group returned", "errno %v", errno)
}
