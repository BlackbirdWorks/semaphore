//go:build !unix

package relayapp_test

import (
	"syscall"
	"testing"
)

// deliverSignal skips the test: a process that is not a Unix one has no way to send itself SIGTERM or SIGHUP.
func deliverSignal(tb testing.TB, _ syscall.Signal) {
	tb.Helper()
	tb.Skip("signals are delivered by kill(2), which this platform does not have")
}
