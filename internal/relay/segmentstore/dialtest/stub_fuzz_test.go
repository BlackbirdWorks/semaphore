package dialtest_test

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// pingWire is the command PING on the wire.
const pingWire = "*1\r\n$4\r\nPING\r\n"

// FuzzStubWire holds the command reader of the stub to hostile bytes: whatever a client writes (a count or a length
// that is negative, huge or no number, a cut command, a command with too few arguments) the stub does not panic (a
// panic in its goroutine would end the whole test binary) and it ends the exchange: a client that closes its side
// reads the end of the connection, never a stall.
func FuzzStubWire(f *testing.F) {
	for _, seed := range []string{
		"", pingWire, "*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n", "*1\r\n$4\r\nPI", "*0\r\n", "*-5\r\n", "*x\r\n",
		"*1\r\n$-1\r\n", "*1\r\n$9999999999\r\n", "*1\r\n$9223372036854775807\r\n", "*9223372036854775807\r\n",
		"*1\r\n:4\r\nPING\r\n", "*1\r\n$3\r\nGET\r\n", "*1\r\n$10\r\nSMISMEMBER\r\n",
		"*1\r\n$4\r\nSCAN\r\n", "*4\r\n$4\r\nSCAN\r\n$1\r\n1\r\n$5\r\nCOUNT\r\n$19\r\n9223372036854775807\r\n",
		"*4\r\n$8\r\nGETRANGE\r\n$1\r\nk\r\n$1\r\n0\r\n$19\r\n9223372036854775807\r\n",
		"*1\r\n$5\r\nMULTI\r\n*1\r\n$6\r\nEXISTS\r\n*1\r\n$10\r\nSMISMEMBER\r\n*1\r\n$4\r\nEXEC\r\n",
		"*2\r\n$10\r\nSMISMEMBER\r\n$1\r\ns\r\n",
		"*1\r\n$5\r\nSSCAN\r\n", "*1\r\n$5\r\nHMGET\r\n", "*2\r\n$5\r\nHMGET\r\n$1\r\nh\r\n", "*1\r\n$4\r\nAUTH\r\n",
		"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n*1\r\n$4\r\nPING\r\n", "garbage\r\n", "*+1\r\n$4\r\nPING\r\n",
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		// one stub for each input: it keeps its connections, and an input must reproduce alone
		stub := dialtest.StartStub(t, map[string][]string{"s": {"a"}}, map[string]string{"k": "v"})

		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", stub.Address())
		require.NoError(t, err)

		//nolint:errcheck // best-effort cleanup in defer
		defer func() { _ = conn.Close() }()

		//idioms:allow wallclock: socket deadline uses Go runtime poller clock
		require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

		tcp, ok := conn.(*net.TCPConn)
		require.True(t, ok)

		sent := make(chan error, 1)

		go func() {
			_, writeErr := tcp.Write(data)
			if writeErr == nil {
				writeErr = tcp.CloseWrite()
			}

			sent <- writeErr
		}()

		_, readErr := io.Copy(io.Discard, conn)

		// a stub that drops a client with bytes unread resets the connection: that is an end too; only a stall fails
		for _, got := range []error{readErr, <-sent} {
			var netErr net.Error

			require.False(
				t,
				errors.As(got, &netErr) && netErr.Timeout(),
				"the stub did not end the exchange of %q",
				data,
			)
		}
	})
}
