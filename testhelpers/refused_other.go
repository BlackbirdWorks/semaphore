//go:build !unix

package testhelpers

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

// RefusedAddr returns a loopback address that refuses connections: the port of a listener that was closed. Only
// platforms without a bound-but-not-listening socket use it, so the port can in theory be taken again.
func RefusedAddr(tb testing.TB) string {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	addr := listener.Addr().String()

	require.NoError(tb, listener.Close())

	return addr
}
