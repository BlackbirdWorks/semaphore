package corehttp_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

const (
	badKeyUUID    = "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44"
	badKeyBody    = `{"context":{"targetingKey":"user-1"}}`
	badKeySingle  = "/ofrep/v1/evaluate/flags/bool-flag"
	wrongKey      = "wrong"
	badKeyRefused = `{"message":"Unauthorized"}` + "\n"
	badKeyBearer  = `{"message":"authenticating the API key: code=401, message=invalid key"}` + "\n"
)

// publicRig is a rig with a flag set that has a UUID shaped key and a flag set that has no key (the public flags).
func publicRig(tb testing.TB) *v2 {
	tb.Helper()

	rig := newV2(tb)
	rig.sets = append(rig.sets,
		flagspec.FlagSet{Name: "uuid", Sources: []string{flagsObject}, APIKeys: []string{badKeyUUID}},
		flagspec.FlagSet{Name: "public", Sources: []string{flagsObject}},
	)
	rig.publish(tb)
	rig.poll(tb)

	return rig
}

// A request with a wrong key is refused with the 401 and the body it always had, whatever the key looks like, and the
// keys that are configured keep working, a plain string and a UUID among them. The public flags answer a request
// without a key, and a request with a wrong key is still refused (a key that is given never falls back to them).
func TestBadKey(t *testing.T) {
	t.Parallel()

	rig := publicRig(t)
	handler, _ := rig.chain(t)

	tests := []struct {
		name       string
		header     string
		value      string
		wantBody   string
		wantStatus int
	}{
		{name: "plain string key", header: xAPIKey, value: tenantKey, wantStatus: http.StatusOK},
		{name: "UUID shaped key", header: xAPIKey, value: badKeyUUID, wantStatus: http.StatusOK},
		{name: "plain string key as a bearer", header: authzHeader, value: "Bearer " + tenantKey,
			wantStatus: http.StatusOK},
		{name: "UUID shaped key as a bearer", header: authzHeader, value: "Bearer " + badKeyUUID,
			wantStatus: http.StatusOK},
		{name: "no key reaches the public flags", wantStatus: http.StatusOK},
		{name: "wrong plain key is refused beside public flags", header: xAPIKey, value: "wrong-key",
			wantStatus: http.StatusUnauthorized, wantBody: badKeyRefused},
		{name: "wrong UUID shaped key is refused", header: xAPIKey, value: "1b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44",
			wantStatus: http.StatusUnauthorized, wantBody: badKeyRefused},
		{name: "UUID with its last byte changed", header: xAPIKey, value: badKeyUUID[:35] + "5",
			wantStatus: http.StatusUnauthorized, wantBody: badKeyRefused},
		{name: "prefix of a key", header: xAPIKey, value: tenantKey[:5],
			wantStatus: http.StatusUnauthorized, wantBody: badKeyRefused},
		{name: "extended key", header: xAPIKey, value: tenantKey + "0",
			wantStatus: http.StatusUnauthorized, wantBody: badKeyRefused},
		{name: "64 KiB key", header: xAPIKey, value: strings.Repeat("k", 64<<10),
			wantStatus: http.StatusUnauthorized, wantBody: badKeyRefused},
		{name: "wrong bearer", header: authzHeader, value: "Bearer wrong-key",
			wantStatus: http.StatusUnauthorized, wantBody: badKeyBearer},
		{name: "wrong scheme", header: authzHeader, value: "Basic dXNlcjpwYXNz",
			wantStatus: http.StatusUnauthorized, wantBody: `{"message":"invalid value in request header"}` + "\n"},
		{name: "empty Authorization", header: authzHeader, value: "",
			wantStatus: http.StatusUnauthorized, wantBody: `{"message":"invalid value in request header"}` + "\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				badKeySingle,
				strings.NewReader(badKeyBody),
			)
			req.Header.Set("Content-Type", "application/json")

			if tt.header != "" {
				req.Header[http.CanonicalHeaderKey(tt.header)] = []string{tt.value}
			}

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)

			if tt.wantBody != "" {
				assert.Equal(t, tt.wantBody, rec.Body.String())
				assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			}
		})
	}
}

// countingListener counts the bytes that the server reads from its connections.
type countingListener struct {
	net.Listener

	closed chan struct{}
	// closeOnce closes closed when the first connection is closed: the listener serves more than one connection
	// (a client may open a second one), and a channel is closed once.
	closeOnce sync.Once
	read      atomic.Int64
}

type countingConn struct {
	net.Conn

	owner *countingListener
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, fmt.Errorf("accepting: %w", err)
	}

	return &countingConn{Conn: conn, owner: l}, nil
}

func (c *countingConn) Read(p []byte) (int, error) {
	read, err := c.Conn.Read(p)
	c.owner.read.Add(int64(read))

	if errors.Is(err, io.EOF) {
		return read, io.EOF
	}

	if err != nil {
		return read, fmt.Errorf("read: %w", err)
	}

	return read, nil
}

func (c *countingConn) Close() error {
	c.owner.closeOnce.Do(func() { close(c.owner.closed) })

	err := c.Conn.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

// A refused request does not make the server read its body: on HTTP/1 the answer carries "Connection: close" and the
// server closes the connection with the body unread, instead of reading up to 256 KiB of it to reuse the connection.
func TestBadKey_UnreadBody(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	handler, _ := rig.chain(t)

	tests := []struct {
		name       string
		key        string
		path       string
		wantStatus int
		wantClosed bool
	}{
		{
			name:       "wrong key, single",
			key:        "wrong",
			path:       badKeySingle,
			wantStatus: http.StatusUnauthorized,
			wantClosed: true,
		},
		{name: "wrong key, bulk", key: wrongKey, path: "/ofrep/v1/evaluate/flags", wantStatus: http.StatusUnauthorized,
			wantClosed: true},
		{name: "wrong key, collector", key: wrongKey, path: "/v1/data/collector", wantStatus: http.StatusUnauthorized,
			wantClosed: true},
		{name: "wrong UUID key, eval", key: "9b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44", path: evalPath,
			wantStatus: http.StatusUnauthorized, wantClosed: true},
	}

	const bodySize = 8 << 20

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server, listener := startCounting(t, handler)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+tt.path,
				io.LimitReader(zeroReader{}, bodySize))
			require.NoError(t, err)

			req.ContentLength = bodySize
			req.Header.Set("X-Api-Key", tt.key)

			client := server.Client()
			resp, err := client.Do(req)
			// the server may close the connection while the client still writes: the answer is still read.
			require.NoError(t, err)

			_, _ = io.Copy(io.Discard, resp.Body)
			require.NoError(t, resp.Body.Close())

			<-listener.closed

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.Equal(t, tt.wantClosed, resp.Close)
			// the request line and the headers, not the body: far below the 256 KiB that net/http reads to reuse a connection.
			assert.Less(t, listener.read.Load(), int64(32<<10))
		})
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)

	return len(p), nil
}

// seriesCount is the number of series of the registry.
func seriesCount(tb testing.TB, metrics *metric.Metrics) int {
	tb.Helper()

	families, err := metrics.Registry.Gather()
	require.NoError(tb, err)

	total := 0
	for _, family := range families {
		total += len(family.GetMetric())
	}

	return total
}

// liveHeap is the live heap after a collection.
func liveHeap() uint64 {
	var stats runtime.MemStats

	runtime.GC()
	runtime.ReadMemStats(&stats)

	return stats.HeapAlloc
}

// sendRefused sends one request with the key to the endpoint, and returns the status.
func sendRefused(
	t *testing.T, handler http.Handler, sink *sinkWriter, endpoint *refusalEndpoint, key string, body []byte,
) int {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), endpoint.method, endpoint.path, http.NoBody)
	// the host is the client's too: every request has its own.
	req.Host = "h" + key + ".example"
	if endpoint.keyInQuery {
		req.URL.RawQuery = "apiKey=" + key
	} else {
		req.Header.Set(xAPIKey, key)
	}

	if endpoint.method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
	}

	sink.reset()
	handler.ServeHTTP(sink, req)

	return sink.status
}

// A flood of requests with distinct wrong keys, some with a 1 MiB body, next to valid requests: the valid requests
// are served, the number of series of the metrics does not grow, and the live heap after a collection stays within
// maxGrowth of what it was after the warm-up. It is not parallel on purpose: the heap is a process-wide number, and
// the parallel tests of the package only start after the serial ones ended, so none runs beside it.
func TestBadKey_Flood(t *testing.T) {
	// The test is serial because it measures the heap of the whole process: no parallel test may run beside it. Setting
	// an environment variable forbids t.Parallel (as the other serial tests of the repository do) and, unlike
	// t.Chdir, changes nothing the test reads.
	t.Setenv("SEMAPHORE_BADKEY_FLOOD_SERIAL", "1")

	const (
		refused   = 200_000
		workers   = 4
		maxGrowth = 8 << 20
		bigEvery  = 997
		validOne  = 40
	)

	rig := newV2(t)
	handler, metrics := rig.chain(t)

	bigBody := bytes.Repeat([]byte(" "), 1<<20)
	endpoints := refusalEndpoints()

	send := func(sink *sinkWriter, endpoint refusalEndpoint, key string, body []byte) int {
		return sendRefused(t, handler, sink, &endpoint, key, body)
	}

	flood := func(from, until int) {
		var wg sync.WaitGroup

		for worker := range workers {
			wg.Go(func() {
				sink := &sinkWriter{header: http.Header{}}

				for i := from + worker; i < until; i += workers {
					endpoint := endpoints[i%len(endpoints)]
					body := []byte(endpoint.body)

					if i%bigEvery == 0 {
						body = bigBody
					}

					if i%13 == 0 {
						// a path that no route serves, with a path and a host of its own
						unrouted := refusalEndpoint{
							name:   "unrouted",
							method: http.MethodGet,
							path:   "/nowhere/" + strconv.Itoa(i),
						}
						assert.Equal(t, http.StatusNotFound, send(sink, unrouted, "u"+strconv.Itoa(i), nil), "no route")
					}

					got := send(sink, endpoint, "flood-"+strconv.Itoa(i)+"-"+badKeyUUID, body)
					assert.Equal(t, http.StatusUnauthorized, got, endpoint.name)
				}
			})
		}

		wg.Go(func() {
			sink := &sinkWriter{header: http.Header{}}

			for range validOne {
				got := send(sink, endpoints[0], tenantKey, []byte(endpoints[0].body))
				assert.Equal(t, http.StatusOK, got, "a valid request beside the flood")
			}
		})

		wg.Wait()
	}

	// warm-up: every endpoint refused and served once, so that the series and the pools exist.
	flood(0, 2000)

	baseHeap, baseSeries := liveHeap(), seriesCount(t, metrics)

	flood(2000, refused/2)

	midHeap, midSeries := liveHeap(), seriesCount(t, metrics)

	flood(refused/2, refused)

	endHeap, endSeries := liveHeap(), seriesCount(t, metrics)

	t.Logf("live heap after the warm-up %d, after 100k refusals %d, after 200k %d bytes; series %d",
		baseHeap, midHeap, endHeap, endSeries)

	assert.Equal(t, baseSeries, midSeries, "the number of series after 100k distinct keys")
	assert.Equal(t, baseSeries, endSeries, "the number of series after 200k distinct keys")
	assert.Less(
		t,
		int64(min(midHeap, math.MaxInt64))-int64(min(baseHeap, math.MaxInt64)),
		int64(maxGrowth),
		"heap growth after 100k distinct keys",
	)
	assert.Less(
		t,
		int64(min(endHeap, math.MaxInt64))-int64(min(baseHeap, math.MaxInt64)),
		int64(maxGrowth),
		"heap growth after 200k distinct keys",
	)
}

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
