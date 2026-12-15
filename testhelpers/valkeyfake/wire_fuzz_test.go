package valkeyfake_test

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// FuzzStoreWire holds the request reader of the Valkey stub to hostile bytes: whatever a client writes (a length that
// is negative, huge or past the integer range, a count that is no number, a line that is no header, a cut command, a
// command with the wrong arguments) the stub does not panic (a panic in its goroutine would end the whole test binary
// with a failure that names no test) and it ends the exchange when the client closes its side.
func FuzzStoreWire(f *testing.F) {
	for _, seed := range []string{
		"", "*1\r\n$4\r\nPING\r\n", "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n", "*2\r\n$3\r\nGET\r\n$1\r\na\r\n", "*1\r\n$4\r\nPI",
		"*0\r\n", "*-5\r\n", "*x\r\n", "*1\r\n$-1\r\n", "*1\r\n$9999999999\r\n", "*1\r\n$9223372036854775807\r\n",
		"*1\r\n$9223372036854775806\r\nab", "*9999999999\r\n", "*32768\r\n", "*1\r\n\r\n", "*1\r\n\n", "*1\r\nx\r\n",
		"*1\r\n:4\r\nPING\r\n", "*1\r\n$4\r\nPING", "\r\n", "*", "*1\r\n$", "*1\r\n$4294967296\r\nabcd",
		"*2\r\n$4\r\nSCAN\r\n$1\r\nx\r\n", "*3\r\n$6\r\nEXPIRE\r\n$1\r\na\r\n$1\r\nx\r\n", "*2\r\n$4\r\nHSET\r\n$1\r\na\r\n",
		"*4\r\n$5\r\nZADD\r\n$1\r\na\r\n$1\r\nx\r\n$1\r\nm\r\n", "*2\r\n$5\r\nEVALSHA\r\n$1\r\nx\r\n",
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		// one stub for each input: a command may change what the stub does next, and an input must reproduce alone
		store := valkeyfake.Start(t, time.Now)

		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", store.Addr())
		require.NoError(t, err)

		defer func() { _ = conn.Close() }()

		require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

		_, err = conn.Write(data)
		require.NoError(t, err)
		require.NoError(t, conn.(*net.TCPConn).CloseWrite())

		requireEnded(t, conn, data)
	})
}

// A length that is huge, past the integer range or negative, and a count that is huge, end the exchange: the stub
// neither panics nor allocates what the client says it will send.
func TestStoreHostileLengths(t *testing.T) {
	t.Parallel()

	store := valkeyfake.Start(t, time.Now)
	addr := store.Addr()

	tests := map[string]string{
		"huge word":       "*1\r\n$9999999999\r\n",
		"word past int":   "*1\r\n$9223372036854775807\r\n",
		"word over limit": "*1\r\n$268435457\r\nabcd",
		"negative word":   "*1\r\n$-1\r\n",
		"huge count":      "*9999999999\r\n",
		"count past int":  "*9223372036854775807\r\n",
		"negative count":  "*-5\r\n",
		"cut word":        "*1\r\n$100\r\nabc",
		"header not bulk": "*1\r\n:4\r\nPING\r\n",
		"GET with no key": "*1\r\n$3\r\nGET\r\n",
		"SET with no value": "*2\r\n$3\r\nSET\r\n$1\r\na\r\n",
		"HSET with no field": "*2\r\n$4\r\nHSET\r\n$1\r\na\r\n",
	}

	for name, wire := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
			require.NoError(t, err)

			defer func() { _ = conn.Close() }()

			require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

			_, err = io.WriteString(conn, wire)
			require.NoError(t, err)
			require.NoError(t, conn.(*net.TCPConn).CloseWrite())

			requireEnded(t, conn, []byte(wire))
		})
	}
}

// requireEnded reads the connection to its end. A stub that drops a client with bytes unread resets the connection:
// that is an end too; only a stall (the deadline) is a failure.
func requireEnded(t *testing.T, conn net.Conn, data []byte) {
	t.Helper()

	_, err := io.Copy(io.Discard, conn)

	var netErr net.Error

	require.False(t, errors.As(err, &netErr) && netErr.Timeout(), "the stub did not end the exchange of %q", data)
}
