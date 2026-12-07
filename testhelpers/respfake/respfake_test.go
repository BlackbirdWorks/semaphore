package respfake_test

import (
	"bufio"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/respfake"
)

// oneReply is the integer 1.
const oneReply = ":1\r\n"

func TestServe(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		reply    string
		commands string
		want     []string
		wantEOF  bool
	}{
		"hello, setup and data command": {
			reply:    "-NOPERM x\r\n",
			commands: "*2\r\n$5\r\nhello\r\n$1\r\n3\r\n*3\r\n$6\r\nCLIENT\r\n$7\r\nSETINFO\r\n$1\r\nx\r\n*1\r\n$4\r\nPING\r\n",
			want:     []string{"%1", "+OK", "-NOPERM x"},
		},
		"pipeline gets one reply per command": {
			reply:    oneReply,
			commands: "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n",
			want:     []string{":1", ":1"},
		},
		"garbage drops the connection": {reply: oneReply, commands: "x\r\n", wantEOF: true},
		"bad array size drops it":      {reply: oneReply, commands: "*x\r\n", wantEOF: true},
		"bad bulk header drops it":     {reply: oneReply, commands: "*1\r\nx\r\n", wantEOF: true},
		"bad bulk size drops it":       {reply: oneReply, commands: "*1\r\n$x\r\n", wantEOF: true},
		"empty reply drops the connection": {
			reply:    "",
			commands: "*1\r\n$4\r\nPING\r\n",
			wantEOF:  true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			t.Cleanup(cancel)

			addr := respfake.Serve(t, "%1\r\n+server\r\n+valkey\r\n", tt.reply)

			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, conn.Close()) })

			deadline, _ := ctx.Deadline()

			require.NoError(t, conn.SetDeadline(deadline))

			_, err = io.WriteString(conn, tt.commands)
			require.NoError(t, err)

			reader := bufio.NewReader(conn)

			if tt.wantEOF {
				_, err = reader.ReadString('\n')
				require.ErrorIs(t, err, io.EOF)

				return
			}

			for _, want := range tt.want {
				line, readErr := reader.ReadString('\n')
				require.NoError(t, readErr)
				assert.Equal(t, want+"\r\n", line)

				if want == "%1" { // the rest of the hello map
					for range 2 {
						_, readErr = reader.ReadString('\n')
						require.NoError(t, readErr)
					}
				}
			}
		})
	}
}

// The server records the password of each login (AUTH, and the AUTH option of HELLO) and drops the open connections on
// request, so the next client connects again.
func TestServeRecording(t *testing.T) {
	t.Parallel()

	srv := respfake.ServeRecording(t, respfake.HelloRESP2, oneReply)

	login := func(commands string) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", srv.Addr)
		require.NoError(t, err)

		defer func() { assert.NoError(t, conn.Close()) }()

		deadline, _ := ctx.Deadline()
		require.NoError(t, conn.SetDeadline(deadline))

		_, err = io.WriteString(conn, commands+"*1\r\n$4\r\nPING\r\n")
		require.NoError(t, err)

		reader := bufio.NewReader(conn)
		for range strings.Count(commands, "*") + 1 {
			_, err = reader.ReadString('\n')
			require.NoError(t, err)
		}
	}

	login("*5\r\n$5\r\nHELLO\r\n$1\r\n3\r\n$4\r\nAUTH\r\n$1\r\nu\r\n$3\r\npw1\r\n")
	login("*3\r\n$4\r\nAUTH\r\n$1\r\nu\r\n$3\r\npw2\r\n")
	login("*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n")

	assert.Equal(t, []string{"pw1", "pw2"}, srv.Passwords())

	srv.DropConnections()
	assert.Equal(t, []string{"pw1", "pw2"}, srv.Passwords())
}
