//go:build unix

package testhelpers

import (
	"net"
	"strconv"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// RefusedAddr returns a loopback address that refuses every connection, for the whole test. The port is bound by a
// socket that never listens: the kernel answers a connect to it with a reset (ECONNREFUSED) and, while the socket is
// open, nobody else can bind the port, so a parallel test cannot take it between the pick and the dial (which a
// listener closed before the dial cannot promise). The socket closes when the test ends.
func RefusedAddr(tb testing.TB) string {
	tb.Helper()

	// SOCK_CLOEXEC does not exist on every unix (macOS): the flag is set under the fork lock, as the standard library does
	syscall.ForkLock.RLock()

	sock, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(sock)
	}

	syscall.ForkLock.RUnlock()
	require.NoError(tb, err)
	//nolint:errcheck // best-effort socket cleanup in test helper
	tb.Cleanup(func() { _ = syscall.Close(sock) })

	require.NoError(tb, syscall.Bind(sock, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))

	bound, err := syscall.Getsockname(sock)
	require.NoError(tb, err)

	inet, ok := bound.(*syscall.SockaddrInet4)
	require.True(tb, ok, "socket address should be IPv4")

	return net.JoinHostPort("127.0.0.1", strconv.Itoa(inet.Port))
}
