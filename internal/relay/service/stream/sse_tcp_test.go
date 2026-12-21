package stream_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

const (
	// tcpLabel is the pprof label that marks the goroutines of one test: every goroutine started from a labelled one
	// carries it, the ones of the server and of its connections included.
	tcpLabel = "sse-tcp-test"
	// bigPad is the size of the ETag of an event of the TCP tests: the frame is about twice that (the id and the data
	// both carry it), which is more than the send buffer of a socket (4 MB at most) and the tiny receive buffer of the
	// client together, so the write of one frame to a client that does not read cannot complete.
	bigPad = 3 << 20
	// slowReceiveBuffer is the receive buffer of the client that stops reading: a small one, so a socket holds a few
	// hundred kilobytes of what the server writes at most.
	slowReceiveBuffer = 64 << 10
	// tcpEvents is the number of events published to the clients.
	tcpEvents = 4
	// tcpBlockedWrite is the write timeout of the tests where the slow client must stay connected.
	tcpBlockedWrite = time.Minute
)

// tcpServer is the SSE service on a real listener (127.0.0.1:0). closed gets the remote address of every connection the
// server ended.
type tcpServer struct {
	svc    *stream.SSEBroker
	srv    *httptest.Server
	closed chan string
	subs   chan string
}

// tcpCase is a row of TestSSEService_SlowReaderOnARealSocket.
type tcpCase struct {
	name string
	// wantFastLast is the head of the last event the fast client reads; empty without a fast client.
	wantFastLast string
	// wantSlowLast is the head of the last event the slow client reads when it reads again; empty when the server
	// ends its connection first.
	wantSlowLast string
	writeTimeout time.Duration
	// wantMinSuperseded is the least number of events that took the place of one that waited.
	wantMinSuperseded int
	// wantConnections is the number of clients the service counts when the row ends the slow connection.
	wantConnections int
	// withFast starts a client that keeps up with the stream next to the slow one.
	withFast bool
	// wantSlowSkipped is that the slow client was told of fewer changes than were published.
	wantSlowSkipped bool
}

// tcpEvent is the ETag of event i: a short head the clients find, and the padding.
func tcpEvent(i int) string {
	return fmt.Sprintf("e%02d-", i) + strings.Repeat("x", bigPad)
}

func startTCPServer(ctx context.Context, svc *stream.SSEBroker) *tcpServer {
	server := &tcpServer{svc: svc, closed: make(chan string, 16), subs: make(chan string, 16)}

	svc.SetOnSubscribe(func(id string) { server.subs <- id })

	server.srv = httptest.NewUnstartedServer(http.HandlerFunc(svc.ServeHTTP))
	server.srv.Config.ConnState = func(conn net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			server.closed <- conn.RemoteAddr().String()
		}
	}
	server.srv.Config.BaseContext = func(net.Listener) context.Context { return ctx }
	server.srv.Start()

	return server
}

// slowClient connects on a real socket with a small receive buffer, asks for the stream and never reads (until the
// test says so). It returns its own address, which the server sees as the remote one.
func slowClient(ctx context.Context, t *testing.T, server *tcpServer) (*bufio.Reader, net.Conn) {
	t.Helper()

	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", server.srv.Listener.Addr().String())
	require.NoError(t, err)

	tcp, ok := conn.(*net.TCPConn)
	require.True(t, ok)
	require.NoError(t, tcp.SetReadBuffer(slowReceiveBuffer))

	_, err = fmt.Fprintf(conn, "GET /?stream=%s HTTP/1.1\r\nHost: relay\r\n\r\n", resumeStream)
	require.NoError(t, err)

	return bufio.NewReaderSize(conn, 1<<20), conn
}

// fastClient reads the stream with the standard client and reports the ids of the events it gets, in order.
func fastClient(ctx context.Context, t *testing.T, server *tcpServer, transport *http.Transport) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(
		ctx, http.MethodGet, server.srv.URL+"/?stream="+resumeStream, http.NoBody,
	)
	require.NoError(t, err)

	resp, err := (&http.Client{Transport: transport}).Do(req)
	require.NoError(t, err)

	return resp
}

// readIDs reads event ids from the stream until the event with the head last, and returns the heads (e00, e01, ...) of
// the ids it saw, in order.
func readIDs(t *testing.T, reader *bufio.Reader, last string) []string {
	t.Helper()

	var heads []string

	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err, "the stream ended before %s, after %v", last, heads)

		id, found := strings.CutPrefix(line, "id: ")
		if !found {
			continue
		}

		head, _, _ := strings.Cut(id, "-")
		heads = append(heads, head)

		if head == last {
			return heads
		}
	}
}

// waitClosed waits for the server to end the connection of the address.
func waitClosed(t *testing.T, server *tcpServer, addr string) {
	t.Helper()

	for {
		select {
		case got := <-server.closed:
			if got == addr {
				return
			}
		case <-budget(t).Done():
			require.FailNow(t, "the server did not end the connection of the slow client")
		}
	}
}

// awaitSubscribed waits until n clients are subscribed to the stream.
func awaitSubscribed(t *testing.T, server *tcpServer, n int) {
	t.Helper()

	for range n {
		select {
		case <-server.subs:
		case <-budget(t).Done():
			require.FailNow(t, "a client did not subscribe")
		}
	}
}

// labelled counts the goroutines that carry the label of the test.
func labelled(value string) int {
	var dump bytes.Buffer

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

	total, count := 0, 0

	for line := range strings.SplitSeq(dump.String(), "\n") {
		if n, _, found := strings.Cut(line, " @ "); found {
			//nolint:errcheck // test helper parses controlled fixture input
			count, _ = strconv.Atoi(n)

			continue
		}

		if strings.HasPrefix(line, "# labels:") && strings.Contains(line, `"`+tcpLabel+`":"`+value+`"`) {
			total += count
		}
	}

	return total
}

// A client that stops reading on a real socket costs the server one slot and nothing else.
//
//   - Latest wins: the publisher is never held up, another client gets every change it can keep up with and ends on the
//     newest one, and when the slow client reads again it is told of the newest change (an older one it skipped is not
//     replayed) and the events it did get are in order.
//   - Disconnected: a client that does not take what is written within the write timeout is disconnected by the server:
//     its handler ends, its connection is closed and the service counts no client. The client is the only one in that
//     row, so that the short deadline cannot touch another one (the other row holds its clients up for no longer than
//     the stalled one).
//
// Nothing of the connections is left after the clients are gone.
func TestSSEService_SlowReaderOnARealSocket(t *testing.T) {
	t.Parallel()

	last := fmt.Sprintf("e%02d", tcpEvents-1)

	tests := []tcpCase{
		{
			name: "latest wins", writeTimeout: tcpBlockedWrite, withFast: true, wantFastLast: last, wantSlowLast: last,
			wantSlowSkipped: true, wantMinSuperseded: tcpEvents - 2,
		},
		{name: "disconnected after the write timeout", writeTimeout: 200 * time.Millisecond, wantConnections: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pprof.Do(t.Context(), pprof.Labels(tcpLabel, t.Name()), func(ctx context.Context) { tt.run(ctx, t) })

			assert.Eventually(t, func() bool { return labelled(t.Name()) == 0 }, anonBound, time.Millisecond,
				"goroutines of the server, the service or the clients are left")
		})
	}
}

func (c *tcpCase) run(ctx context.Context, t *testing.T) {
	t.Helper()

	limiter := stream.NewLimiter()
	svc := stream.NewSSEBroker(stream.WithLimiter(limiter), stream.WithWriteTimeout(c.writeTimeout))
	server := startTCPServer(ctx, svc)
	transport := &http.Transport{}

	slowReader, slowConn := slowClient(ctx, t, server)
	subscribed := 1

	var fast *http.Response

	if c.withFast {
		fast = fastClient(ctx, t, server, transport)
		subscribed++
	}

	awaitSubscribed(t, server, subscribed)

	// the publisher returns for every event: no client holds it up
	for i := range tcpEvents {
		require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: tcpEvent(i)}))
	}

	if fast != nil {
		fastIDs := readIDs(t, bufio.NewReaderSize(fast.Body, 1<<20), c.wantFastLast)
		assert.Equal(t, c.wantFastLast, fastIDs[len(fastIDs)-1], "the fast client ends on the newest change")
		assert.IsIncreasing(t, fastIDs)
	}

	slowAddr := slowConn.LocalAddr().String()

	if c.wantSlowLast != "" {
		c.slowReadsAgain(t, limiter, slowReader)
		require.NoError(t, slowConn.Close())
	}

	// the server ends the connection of the client: at once, or by its write deadline
	waitClosed(t, server, slowAddr)

	if c.wantSlowLast == "" {
		assert.Equal(t, c.wantConnections, svc.Connections(), "the client that did not read is gone")
		require.NoError(t, slowConn.Close())
	}

	if fast != nil {
		require.NoError(t, fast.Body.Close())
	}

	transport.CloseIdleConnections()

	//nolint:errcheck // best-effort cleanup in test teardown
	_ = svc.Close(ctx)
	server.srv.Close()
}

// slowReadsAgain reads what the slow client is told when it reads again.
func (c *tcpCase) slowReadsAgain(t *testing.T, limiter *stream.Limiter, reader *bufio.Reader) {
	t.Helper()

	// the slow client held at most one event in its socket and one waiting for it: the others were superseded
	assert.GreaterOrEqual(
		t,
		int(min(staleSSE(limiter), math.MaxInt64)),
		c.wantMinSuperseded,
		"events that took the place of one that waited",
	)

	// the slow client reads again: it gets the newest change last, in order, and not every change
	slowIDs := readSlowIDs(t, reader, c.wantSlowLast)
	assert.Equal(t, c.wantSlowLast, slowIDs[len(slowIDs)-1])
	assert.IsIncreasing(t, slowIDs)
	assert.Equal(t, c.wantSlowSkipped, len(slowIDs) < tcpEvents, "the changes in between were skipped, not queued")
}

// readSlowIDs reads the response of the raw client: the headers first, then the events.
func readSlowIDs(t *testing.T, reader *bufio.Reader, last string) []string {
	t.Helper()

	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)

		if line == "\r\n" {
			break
		}
	}

	// the body is chunked: a line that is the size of a chunk is not an event line, and readIDs skips it
	return readIDs(t, reader, last)
}
