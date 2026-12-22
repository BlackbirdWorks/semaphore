package valkeyfake_test

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// FuzzStoreWire holds the request reader of the Valkey stub to hostile bytes: whatever a client writes (a length that
// is negative, huge or past the integer range, a count that is no number, a line that is no header, a cut command, a
// command with the wrong arguments) the stub does not panic (a panic in its goroutine would end the whole test binary
// with a failure that names no test) and it ends the exchange when the client closes its side.
func FuzzStoreWire(f *testing.F) {
	for _, seed := range []string{
		"", "*1\r\n$4\r\nPING\r\n",
		"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n", "*2\r\n$3\r\nGET\r\n$1\r\na\r\n", "*1\r\n$4\r\nPI",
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

		exchange(t, store.Addr(), data)
	})
}

// A length that is huge, past the integer range or negative, and a count that is huge, end the exchange: the stub
// neither panics nor allocates what the client says it will send.
func TestStoreHostileLengths(t *testing.T) {
	t.Parallel()

	store := valkeyfake.Start(t, time.Now)
	addr := store.Addr()

	tests := map[string]string{
		"huge word":          "*1\r\n$9999999999\r\n",
		"word past int":      "*1\r\n$9223372036854775807\r\n",
		"word over limit":    "*1\r\n$268435457\r\nabcd",
		"negative word":      "*1\r\n$-1\r\n",
		"huge count":         "*9999999999\r\n",
		"count past int":     "*9223372036854775807\r\n",
		"negative count":     "*-5\r\n",
		"cut word":           "*1\r\n$100\r\nabc",
		"header not bulk":    "*1\r\n:4\r\nPING\r\n",
		"GET with no key":    "*1\r\n$3\r\nGET\r\n",
		"SET with no value":  "*2\r\n$3\r\nSET\r\n$1\r\na\r\n",
		"HSET with no field": "*2\r\n$4\r\nHSET\r\n$1\r\na\r\n",
	}

	for name, wire := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			exchange(t, addr, []byte(wire))
		})
	}
}

// exchange writes data to the stub from a goroutine while it reads the replies, closes its side, and reads the
// connection to its end. A stub that drops a client with bytes unread resets the connection, and a write that meets
// the reset fails: those are ends too; only a stall (the deadline) is a failure.
func exchange(t *testing.T, addr string, data []byte) {
	t.Helper()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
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

	for _, got := range []error{readErr, <-sent} {
		var netErr net.Error

		require.False(t, errors.As(got, &netErr) && netErr.Timeout(), "the stub did not end the exchange of %q", data)
	}
}

// A command with too few arguments is refused and changes nothing: the key it named does not exist afterwards.
func TestStoreRefusedArityChangesNothing(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"SET with no value":    "*2\r\n$3\r\nSET\r\n$1\r\nk\r\n",
		"HINCRBY with no step": "*3\r\n$7\r\nHINCRBY\r\n$1\r\nk\r\n$1\r\nf\r\n",
		"ZADD with no member":  "*3\r\n$4\r\nZADD\r\n$1\r\nk\r\n$1\r\n1\r\n",
	}

	for name, wire := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store := valkeyfake.Start(t, time.Now)

			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", store.Addr())
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = conn.Close() }()

			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

			_, err = io.WriteString(conn, wire+"*2\r\n$6\r\nEXISTS\r\n$1\r\nk\r\n")
			require.NoError(t, err)

			reader := bufio.NewReader(conn)

			refusal, err := reader.ReadString('\n')
			require.NoError(t, err)
			assert.Contains(t, refusal, "wrong number of arguments")

			exists, err := reader.ReadString('\n')
			require.NoError(t, err)
			assert.Equal(t, ":0\r\n", exists)
		})
	}
}

// A pipeline that reaches the stub in two writes, cut at every byte, is read as it is read in one: each command gets
// its reply, in order.
func TestStoreSplitPipeline(t *testing.T) {
	t.Parallel()

	const (
		wire = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nvv\r\n*2\r\n$6\r\nEXISTS\r\n$1\r\nk\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"
		want = "+OK\r\n:1\r\n$2\r\nvv\r\n"
	)

	for cut := range len(wire) + 1 {
		t.Run(strconv.Itoa(cut), func(t *testing.T) {
			t.Parallel()

			store := valkeyfake.Start(t, time.Now)

			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", store.Addr())
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = conn.Close() }()

			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

			_, err = io.WriteString(conn, wire[:cut])
			require.NoError(t, err)

			_, err = io.WriteString(conn, wire[cut:])
			require.NoError(t, err)

			got := make([]byte, len(want))
			_, err = io.ReadFull(conn, got)
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		})
	}
}
