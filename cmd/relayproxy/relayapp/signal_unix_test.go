//go:build unix

package relayapp_test

import (
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// deliverSignal sends the signal to this process, as the operator or the orchestrator would.
func deliverSignal(tb testing.TB, signal syscall.Signal) {
	tb.Helper()

	require.NoError(tb, syscall.Kill(os.Getpid(), signal))
}
