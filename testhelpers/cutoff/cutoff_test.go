package cutoff_test

import (
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/cutoff"
)

// A client can connect, and the connection ends before any answer: the address is served by nobody, and it is the
// same address for as long as the test runs.
func TestAddress(t *testing.T) {
	t.Parallel()

	addr := cutoff.Address(t)

	for range 3 {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
		require.NoError(t, err)

		data, err := io.ReadAll(conn)
		require.NoError(t, err)
		assert.Empty(t, data)
		require.NoError(t, conn.Close())
	}

	other := cutoff.Address(t)
	assert.NotEqual(t, addr, other, "two tests never get the same address")
}
