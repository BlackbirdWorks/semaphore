package api_test

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	allFlagsRequest = "POST /v1/allflags HTTP/1.1\r\nHost: relay\r\nContent-Type: application/json\r\n" +
		"Content-Length: %d\r\n\r\n%s"
	allFlagsBody = `{"evaluationContext":{"key":"user-1"}}`
	// the answer is larger than the buffers of a loopback socket (the send and the receive buffer reach 4 and 6 MiB).
	bigAnswerBytes = 15 << 20
	// the write timeout of the tests: the time that a reader that stops has to wait.
	shortWriteTimeout = 300 * time.Millisecond
	// the bound of a wait for an event that must come: only a hang reaches it.
	waitBound = 30 * time.Second
)

// closeWatcher is a listener that tells when a connection that it accepted is closed by the server.
type closeWatcher struct {
	net.Listener

	closed chan struct{}
}

type watchedCloseConn struct {
	net.Conn

	closed chan<- struct{}
	once   sync.Once
}

func (l *closeWatcher) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, fmt.Errorf("accept: %w", err)
	}

	return &watchedCloseConn{Conn: conn, closed: l.closed}, nil
}

func (c *watchedCloseConn) Close() error {
	c.once.Do(func() { c.closed <- struct{}{} })

	err := c.Conn.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

// bigFlagsConfig is a configuration of three flags whose values are size bytes each: the answer of allflags is larger
// than the buffers of a socket, so a client that does not read blocks the write of the server (the file retriever
// reads 16 MiB at most, hence three flags).
func bigFlagsConfig(t *testing.T, size int) *testConf {
	t.Helper()

	file := filepath.Join(t.TempDir(), "flags.yaml")

	var content strings.Builder

	for _, name := range []string{"big-a", "big-b", "big-c"} {
		_, _ = content.WriteString(name + ":\n  variations:\n    on: " + strings.Repeat("x", size) +
			"\n    off: small\n  defaultRule:\n    variation: on\n")
	}

	require.NoError(t, os.WriteFile(file, []byte(content.String()), 0o600))

	cfg := relaymock.FileConfig(file)
	conf := testConfig(t)
	conf.flags = relaymock.NewDefault(t, &cfg)

	return conf
}

func dial(t *testing.T, base string) net.Conn {
	t.Helper()

	parsed, err := url.Parse(base)
	require.NoError(t, err)

	var dialer net.Dialer

	conn, err := dialer.DialContext(t.Context(), "tcp", parsed.Host)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

// A client that does not read a large answer is cut off at the write timeout and the handler ends (the server closes
// the connection after it); a client that reads it gets the whole answer.
func TestServer_WriteTimeout_slowReader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		timeout    time.Duration
		reads      bool
		wantLength int
	}{
		{name: "a reader that stops is cut off", timeout: shortWriteTimeout},
		{
			name: "a reader that reads gets the whole answer", timeout: time.Minute, reads: true,
			wantLength: bigAnswerBytes,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			watcher := &closeWatcher{closed: make(chan struct{}, 4)}
			base := startStreamingServer(t, bigFlagsConfig(t, bigAnswerBytes/3), func(ln net.Listener) net.Listener {
				watcher.Listener = ln

				return watcher
			}, nil, api.WithWriteTimeout(tt.timeout), api.WithIdleTimeout(time.Hour))

			// the health probe of the start used a connection: its close is not the one to wait for
			conn := dial(t, base)
			//idioms:allow wallclock: measures real wall-clock elapsed duration
			started := time.Now()

			_, err := fmt.Fprintf(conn, allFlagsRequest, len(allFlagsBody), allFlagsBody)
			require.NoError(t, err)

			if tt.reads {
				resp, readErr := http.ReadResponse(bufio.NewReader(conn), nil)
				require.NoError(t, readErr)

				//nolint:errcheck // best-effort cleanup in defer
				defer func() { _ = resp.Body.Close() }()

				n, copyErr := io.Copy(io.Discard, resp.Body)
				require.NoError(t, copyErr)
				assert.Greater(t, n, int64(tt.wantLength))

				return
			}

			// the connection of the request is closed by the server when its write failed
			select {
			case <-watcher.closed:
			case <-time.After(waitBound):
				require.FailNow(t, "the server did not close the connection of a client that does not read")
			}

			assert.GreaterOrEqual(t, time.Since(started), tt.timeout, "not cut before the deadline")
		})
	}
}

// The streams are not cut by the write timeout of the server: an SSE stream that gets a heartbeat and a websocket
// that answers a ping after the timeout are open.
func TestServer_WriteTimeout_streams(t *testing.T) {
	t.Parallel()

	const heartbeat = 50 * time.Millisecond

	base := startStreamingServer(t, testConfig(t), func(ln net.Listener) net.Listener { return ln },
		[]stream.Option{stream.WithSSEHeartbeatInterval(heartbeat)}, api.WithWriteTimeout(shortWriteTimeout))

	t.Run("sse", func(t *testing.T) {
		t.Parallel()

		//idioms:allow wallclock: measures real wall-clock elapsed duration
		started := time.Now()
		resp, err := testclient.New(t).Do(mustGet(t, base+streamV1Sse))
		require.NoError(t, err)

		//nolint:errcheck // best-effort cleanup in defer
		defer func() { _ = resp.Body.Close() }()

		require.Equal(t, http.StatusOK, resp.StatusCode)

		// heartbeats, until one that was written after the timeout
		reader := bufio.NewReader(resp.Body)
		for time.Since(started) < 3*shortWriteTimeout {
			_, readErr := reader.ReadString('\n')
			require.NoError(t, readErr, "the stream is open after the write timeout")
		}
	})

	t.Run("websocket", func(t *testing.T) {
		t.Parallel()

		conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(),
			"ws"+strings.TrimPrefix(base, "http")+streamV1Ws, nil)
		require.NoError(t, err)

		//nolint:errcheck // best-effort cleanup in defer
		defer func() { _ = resp.Body.Close() }()
		//nolint:errcheck // best-effort cleanup in defer
		defer func() { _ = conn.Close() }()

		var ponged atomic.Bool

		// the pong ends the read: the read deadline is now
		conn.SetPongHandler(func(string) error {
			ponged.Store(true)

			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			return conn.SetReadDeadline(time.Now())
		})
		//idioms:allow wallclock: socket deadline uses Go runtime poller clock
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(waitBound)))

		// the client pings when the timeout is long past: the server answers on the connection that the timeout of
		// the server did not close
		timer := time.AfterFunc(3*shortWriteTimeout, func() {
			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			//nolint:errcheck // best-effort write in test handler or fake
			_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(waitBound))
		})
		defer timer.Stop()

		for {
			_, _, readErr := conn.ReadMessage()
			if readErr != nil {
				require.ErrorIs(t, readErr, os.ErrDeadlineExceeded)
				assert.True(t, ponged.Load(), "the pong came: the connection was open")

				return
			}
		}
	})
}

// The ops listener has no write timeout: a response that takes longer than the timeout of the API listener (a trace
// of one second) is written.
func TestServer_WriteTimeout_opsPort(t *testing.T) {
	t.Parallel()

	conf := testConfig(t)
	conf.settings.Pprof = true

	startStreamingServer(t, conf, func(ln net.Listener) net.Listener { return ln }, nil,
		api.WithWriteTimeout(100*time.Millisecond))

	resp, err := testclient.New(t).Do(mustGet(t, conf.opsURL+"/debug/pprof/trace?seconds=1"))
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.NotEmpty(t, body)
}

func mustGet(t *testing.T, target string) *http.Request {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	require.NoError(t, err)

	return req
}
