//go:build bench

package corehttp_test

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

const (
	// envIdleStreams sets the number of idle streams of TestStreams_IdleLoad.
	envIdleStreams = "SEMAPHORE_STREAM_LOAD_CONNS"
	// defaultIdleStreams is the number of idle streams when the environment sets none.
	defaultIdleStreams = 2000
	// idleStreamBound is the heap that one idle stream may hold, in bytes: a bound that a leak per stream crosses, not
	// a benchmark (the measure is logged).
	idleStreamBound = 64 << 10
)

// heapInUse is the live heap after two collections.
func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()

	var stats runtime.MemStats

	runtime.ReadMemStats(&stats)

	return stats.HeapAlloc
}

// Many idle streams on one replica: every one of them is served (the cap is just above the count), the next one is
// refused, and the heap per stream is measured. The clients are bare connections that read the first bytes and then
// sit idle, so that the measure is the server and a few hundred bytes of the client.
func TestStreams_IdleLoad(t *testing.T) {
	t.Parallel()

	count := defaultIdleStreams

	if value := os.Getenv(envIdleStreams); value != "" {
		parsed, err := strconv.Atoi(value)
		require.NoError(t, err)

		count = parsed
	}

	rig := newV2With(t, &v2Options{streamOpts: []stream.Option{stream.WithMaxStreams(count)}})
	handler, _ := rig.chain(t)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	before := heapInUse()
	conns := make([]net.Conn, 0, count)

	t.Cleanup(func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	})

	request := "GET " + ssePath + " HTTP/1.1\r\nHost: relay\r\nX-Api-Key: " + tenantKey + "\r\n\r\n"

	for range count {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", server.Listener.Addr().String())
		require.NoError(t, err)

		conns = append(conns, conn)

		_, err = conn.Write([]byte(request))
		require.NoError(t, err)

		reader := bufio.NewReader(conn)
		status, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, "HTTP/1.1 200 OK\r\n", status)

		// the headers end at the blank line; the first bytes of the stream follow
		for line := ""; line != "\r\n"; {
			line, err = reader.ReadString('\n')
			require.NoError(t, err)
		}
	}

	after := heapInUse()

	assert.Equal(t, count, rig.streams.Limiter().Open())

	perStream := (after - before) / uint64(count)

	t.Logf("%d idle streams: %d bytes of heap each (server and client side, one process)", count, perStream)
	assert.Less(t, perStream, uint64(idleStreamBound))

	// the stream over the cap is refused
	refused := httptest.NewRecorder()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ssePath, http.NoBody)
	require.NoError(t, err)

	req.Header.Set(apiKeyHeader, tenantKey)
	handler.ServeHTTP(refused, req)
	assert.Equal(t, http.StatusServiceUnavailable, refused.Code)
}
