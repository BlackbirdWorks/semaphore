package stream_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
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

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

const (
	// tcpLabel is the pprof label that marks the goroutines of one test: every goroutine started from a labelled one
	// carries it, the ones of the server and of its connections included.
	tcpLabel = "sse-tcp-test"
	// bigPad is the size of the ETag of an event of the TCP tests: the frame is about twice that (the id and the data
	// both carry it), which is more than the send buffer of a socket (4 MB at most) and the tiny receive buffer of the
	// client together, so the write of one frame to a client that does not read cannot complete.
	bigPad = 5 << 20
	// slowReceiveBuffer is the receive buffer of the client that stops reading: a small one, so a socket holds a few
	// hundred kilobytes of what the server writes at most.
	slowReceiveBuffer = 64 << 10
	// tcpEvents is the number of events published to the clients.
	tcpEvents = 6
	// tcpBlockedWrite is the write timeout of the tests where the slow client must stay connected.
	tcpBlockedWrite = time.Minute
)

// tcpEvent is the ETag of event i: a short head the clients find, and the padding.
func tcpEvent(i int) string {
	return fmt.Sprintf("e%02d-", i) + strings.Repeat("x", bigPad)
}

// tcpServer is the SSE service on a real listener (127.0.0.1:0). closed gets the remote address of every connection the
// server ended.
type tcpServer struct {
	svc    *stream.SSEServiceImpl
	srv    *httptest.Server
	closed chan string
	subs   chan string
}

func startTCPServer(ctx context.Context, svc *stream.SSEServiceImpl) *tcpServer {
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

	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

	total, count := 0, 0

	for line := range strings.SplitSeq(dump.String(), "\n") {
		if n, _, found := strings.Cut(line, " @ "); found {
			count, _ = strconv.Atoi(n)

			continue
		}

		if strings.HasPrefix(line, "# labels:") && strings.Contains(line, `"`+tcpLabel+`":"`+value+`"`) {
			total += count
		}
	}

	return total
}

// A client that stops reading on a real socket costs the server one slot and nothing else: the publisher is never held
// up, another client gets every change it can keep up with and ends on the newest one, and when the slow client reads
// again it is told of the newest change (an older one it skipped is not replayed) and the events it did get are in
// order. Nothing of the connections is left after the clients are gone.
func TestSSEServiceSlowReaderOnARealSocket_LatestWins(t *testing.T) {
	t.Parallel()

	pprof.Do(t.Context(), pprof.Labels(tcpLabel, t.Name()), func(ctx context.Context) {
		limiter := stream.NewLimiter()
		svc := stream.NewSSEService(stream.WithLimiter(limiter), stream.WithWriteTimeout(tcpBlockedWrite))
		server := startTCPServer(ctx, svc)
		transport := &http.Transport{}

		slowReader, slowConn := slowClient(ctx, t, server)
		fast := fastClient(ctx, t, server, transport)
		fastReader := bufio.NewReaderSize(fast.Body, 1<<20)

		awaitSubscribed(t, server, 2)

		// the publisher returns for every event: no client holds it up
		for i := range tcpEvents {
			require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: tcpEvent(i)}))
		}

		last := fmt.Sprintf("e%02d", tcpEvents-1)

		fastIDs := readIDs(t, fastReader, last)
		assert.Equal(t, last, fastIDs[len(fastIDs)-1], "the fast client ends on the newest change")
		assert.IsIncreasing(t, fastIDs)

		// the slow client held at most one event in its socket and one waiting for it: the others were superseded
		assert.GreaterOrEqual(t, int(staleSSE(limiter)), tcpEvents-2, "events that took the place of one that waited")

		// the slow client reads again: it gets the newest change last, in order, and not every change
		slowIDs := readSlowIDs(t, slowReader, last)
		assert.Equal(t, last, slowIDs[len(slowIDs)-1])
		assert.IsIncreasing(t, slowIDs)
		assert.Less(t, len(slowIDs), tcpEvents, "the changes in between were skipped, not queued")

		slowAddr := slowConn.LocalAddr().String()

		require.NoError(t, slowConn.Close())
		waitClosed(t, server, slowAddr)

		require.NoError(t, fast.Body.Close())
		transport.CloseIdleConnections()
		svc.Close()
		server.srv.Close()
	})

	assert.Eventually(t, func() bool { return labelled(t.Name()) == 0 }, anonBound, time.Millisecond,
		"goroutines of the server, the service or the clients are left")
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

// A client that does not take what is written within the write timeout is disconnected by the server, whatever the
// other clients do, and the other clients are not held up while it waits.
func TestSSEServiceSlowReaderOnARealSocket_DisconnectedAfterTheWriteTimeout(t *testing.T) {
	t.Parallel()

	pprof.Do(t.Context(), pprof.Labels(tcpLabel, t.Name()), func(ctx context.Context) {
		limiter := stream.NewLimiter()
		svc := stream.NewSSEService(stream.WithLimiter(limiter), stream.WithWriteTimeout(2*time.Second))
		server := startTCPServer(ctx, svc)
		transport := &http.Transport{}

		_, slowConn := slowClient(ctx, t, server)
		fast := fastClient(ctx, t, server, transport)
		fastReader := bufio.NewReaderSize(fast.Body, 1<<20)

		awaitSubscribed(t, server, 2)

		for i := range tcpEvents {
			require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: tcpEvent(i)}))
		}

		last := fmt.Sprintf("e%02d", tcpEvents-1)

		fastIDs := readIDs(t, fastReader, last)
		assert.Equal(t, last, fastIDs[len(fastIDs)-1])

		// the server gives up on the client that does not read, by its write deadline
		waitClosed(t, server, slowConn.LocalAddr().String())

		assert.Equal(t, 1, svc.Connections(), "only the client that reads is left")

		require.NoError(t, slowConn.Close())
		require.NoError(t, fast.Body.Close())
		transport.CloseIdleConnections()
		svc.Close()
		server.srv.Close()
	})

	assert.Eventually(t, func() bool { return labelled(t.Name()) == 0 }, anonBound, time.Millisecond,
		"goroutines of the server, the service or the clients are left")
}
