package corehttp_test

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wireBodySize is the size of the body that a refused raw request offers to the server.
const wireBodySize = 8 << 20

// startCounting serves the handler on a listener that counts the bytes the server reads.
func startCounting(t *testing.T, handler http.Handler) (*httptest.Server, *countingListener) {
	t.Helper()

	listener := &countingListener{closed: make(chan struct{})}

	var err error

	listener.Listener, err = (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := httptest.NewUnstartedServer(handler)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)

	return server, listener
}

// pushChunked sends a chunked body of wireBodySize bytes, until the server stops reading.
func pushChunked(conn net.Conn) {
	chunk := strings.Repeat("a", 64<<10)
	frame := fmt.Sprintf("%x\r\n%s\r\n", len(chunk), chunk)

	for sent := 0; sent < wireBodySize; sent += len(chunk) {
		_, err := io.WriteString(conn, frame)
		if err != nil {
			return
		}
	}
}

// A refused request with a chunked body (no Content-Length) makes the server read at most what net/http reads of an
// unread body before it closes the connection (256 KiB, its own bound) and the headers, never the 8 MiB on offer,
// on every endpoint that checks a key. A body with a Content-Length reads nothing (TestBadKey_UnreadBody).
func TestBadKey_UnreadChunkedBody(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	handler, _ := rig.chain(t)

	for _, endpoint := range refusalEndpoints() {
		if endpoint.method != http.MethodPost {
			continue
		}

		t.Run(endpoint.name, func(t *testing.T) {
			t.Parallel()

			server, listener := startCounting(t, handler)

			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", server.Listener.Addr().String())
			require.NoError(t, err)

			t.Cleanup(func() { _ = conn.Close() })

			head := "POST " + endpoint.path + " HTTP/1.1\r\nHost: example\r\nX-Api-Key: wrong\r\n" +
				"Content-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n"
			_, err = io.WriteString(conn, head)
			require.NoError(t, err)

			go pushChunked(conn)

			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)

			_, _ = io.Copy(io.Discard, resp.Body)
			require.NoError(t, resp.Body.Close())

			<-listener.closed

			assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
			assert.True(t, resp.Close, "the connection is closed")
			assert.Less(t, listener.read.Load(), int64(300<<10))
		})
	}
}

// A refused request that waits for "100 Continue" is answered with the refusal alone, and its body is never asked
// for: the server reads nothing but the headers.
func TestBadKey_ExpectContinue(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	handler, _ := rig.chain(t)

	for _, endpoint := range refusalEndpoints() {
		if endpoint.method != http.MethodPost {
			continue
		}

		t.Run(endpoint.name, func(t *testing.T) {
			t.Parallel()

			server, listener := startCounting(t, handler)

			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", server.Listener.Addr().String())
			require.NoError(t, err)

			t.Cleanup(func() { _ = conn.Close() })

			head := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: example\r\nX-Api-Key: wrong\r\n"+
				"Content-Type: application/json\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n",
				endpoint.path, wireBodySize)
			_, err = io.WriteString(conn, head)
			require.NoError(t, err)

			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, http.StatusUnauthorized, resp.StatusCode, "the first answer is the refusal, not 100")
			assert.True(t, resp.Close)
			assert.Less(t, listener.read.Load(), int64(32<<10))
		})
	}
}

// A refused request without a body keeps its connection: the next request of the connection is served by it.
func TestBadKey_KeepAliveWithoutBody(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	handler, _ := rig.chain(t)

	tests := []struct {
		name string
		head string
	}{
		{name: "GET", head: "GET /v1/flag/change HTTP/1.1\r\nHost: example\r\nX-Api-Key: wrong\r\n\r\n"},
		{name: "stream GET", head: "GET /stream/v1/sse/flag/change?apiKey=wrong HTTP/1.1\r\nHost: example\r\n\r\n"},
		{name: "POST with an empty body", head: "POST /ofrep/v1/evaluate/flags HTTP/1.1\r\nHost: example\r\n" +
			"X-Api-Key: wrong\r\nContent-Length: 0\r\n\r\n"},
		{name: "huma POST with an empty body", head: "POST /v1/data/collector HTTP/1.1\r\nHost: example\r\n" +
			"X-Api-Key: wrong\r\nContent-Length: 0\r\n\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server, _ := startCounting(t, handler)

			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", server.Listener.Addr().String())
			require.NoError(t, err)

			t.Cleanup(func() { _ = conn.Close() })

			reader := bufio.NewReader(conn)

			for range 3 {
				_, err = io.WriteString(conn, tt.head)
				require.NoError(t, err)

				resp, readErr := http.ReadResponse(reader, nil)
				require.NoError(t, readErr)

				_, _ = io.Copy(io.Discard, resp.Body)
				require.NoError(t, resp.Body.Close())

				assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
				assert.False(t, resp.Close, "the connection is kept")
			}
		})
	}
}

// On HTTP/2 a refused request that streams a large body is answered and its stream is reset: the server reads a small
// part of the body, and the connection survives, so the next request of the client (a valid one) reuses it.
func TestBadKey_HTTP2StreamReset(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	handler, _ := rig.chain(t)

	listener := &countingListener{closed: make(chan struct{})}

	var err error

	listener.Listener, err = (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := httptest.NewUnstartedServer(handler)
	server.Listener = listener
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)

	client := server.Client()

	type answer struct {
		connection string
		status     int
		proto      int
		reused     bool
	}

	send := func(key string, body io.Reader) answer {
		var reused bool

		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
		})

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+badKeySingle, body)
		require.NoError(t, reqErr)

		req.Header.Set("X-Api-Key", key)
		req.Header.Set("Content-Type", "application/json")

		resp, doErr := client.Do(req)
		require.NoError(t, doErr)

		_, _ = io.Copy(io.Discard, resp.Body)
		require.NoError(t, resp.Body.Close())

		return answer{
			status: resp.StatusCode, proto: resp.ProtoMajor, reused: reused,
			connection: resp.Header.Get("Connection"),
		}
	}

	first := send(tenantKey, strings.NewReader(badKeyBody))
	require.Equal(t, http.StatusOK, first.status)
	require.Equal(t, 2, first.proto, "HTTP/2")

	before := listener.read.Load()

	refused := send("wrong", io.LimitReader(zeroReader{}, wireBodySize))
	assert.Equal(t, http.StatusUnauthorized, refused.status)
	assert.Equal(t, 2, refused.proto)
	assert.Empty(t, refused.connection, "no Connection header on HTTP/2")
	assert.True(t, refused.reused, "the refused request shares the connection")

	// flow control stops the client at the window of the stream: far below the body on offer.
	assert.Less(t, listener.read.Load()-before, int64(wireBodySize/4))

	valid := send(tenantKey, strings.NewReader(badKeyBody))
	assert.Equal(t, http.StatusOK, valid.status)
	assert.True(t, valid.reused, "the connection survives the refused stream")
}
