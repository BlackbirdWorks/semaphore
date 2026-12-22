//go:build bench

package semaphore_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// idleClients is how many idle clients each iteration of BenchmarkIdleStreams holds open.
const idleClients = 1000

// memorySample is what the process holds at one moment, after a garbage collection.
type memorySample struct {
	heap, stack uint64
	goroutines  int
}

func sampleMemory() memorySample {
	//nolint:revive // forced double GC before reading live heap MemStats in benchmark
	runtime.GC()
	//nolint:revive // second GC pass clears weak pointers and finalizers before MemStats
	runtime.GC()

	var ms runtime.MemStats

	runtime.ReadMemStats(&ms)

	return memorySample{heap: ms.HeapInuse, stack: ms.StackInuse, goroutines: runtime.NumGoroutine()}
}

// BenchmarkIdleStreams is what an idle stream client costs: 1,000 clients are connected to the handler and read
// nothing, and the heap in use, the stack in use and the goroutines are counted for each, after a garbage collection.
// Both ends of every connection live in the test process, so the figures are the sum of the client and the server
// (the same on both sides of a comparison). It reports; there is no assertion on the numbers. Run it with
// -benchtime 1x to take a single sample; without it, the timer includes the measurement so benchtime completes.
func BenchmarkIdleStreams(b *testing.B) {
	b.Run("websocket", func(b *testing.B) { benchIdle(b, idleWebsocketRun) })
	b.Run("sse", func(b *testing.B) { benchIdle(b, idleSSERun) })
}

// benchIdle runs one measurement for each iteration: run connects the clients, waits until the server holds them all
// and returns how many it holds and what closes them.
func benchIdle(b *testing.B, run func(b *testing.B) (int, func())) {
	b.Helper()

	b.ReportAllocs()

	for b.Loop() {
		before := sampleMemory()
		held, closeAll := run(b)
		after := sampleMemory()

		require.Equal(b, idleClients, held)
		b.ReportMetric(float64(after.heap-before.heap)/idleClients, "heap-B/client")
		b.ReportMetric(float64(after.stack-before.stack)/idleClients, "stack-B/client")
		b.ReportMetric(float64(after.goroutines-before.goroutines)/idleClients, "goroutines/client")

		closeAll()
	}
}

func idleWebsocketRun(b *testing.B) (int, func()) {
	b.Helper()

	broker := stream.NewWebsocketBroker()
	ctrl := semaphore.NewWsFlagChange(broker, newDefaultFlagsetMgr())
	mux := http.NewServeMux()
	mux.Handle(getWsV1Route, helper.Handle(ctrl.Handler, false))

	server := httptest.NewServer(mux)
	closeClients := openIdleWebsockets(b, server.URL)

	require.Eventually(b, func() bool { return broker.Connections() == idleClients }, time.Minute, 10*time.Millisecond)

	return broker.Connections(), func() {
		closeClients()
		server.Close()
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = broker.Close(context.Background())
	}
}

func idleSSERun(b *testing.B) (int, func()) {
	b.Helper()

	broker := stream.NewSSEBroker()
	ctrl := semaphore.NewSSEFlagChange(broker, newDefaultFlagsetMgr())
	mux := http.NewServeMux()
	mux.Handle(getStreamV1Route, helper.Handle(ctrl.Handler, false))

	server := httptest.NewServer(mux)
	closeClients := openIdleSSE(b, server.URL)

	require.Eventually(b, func() bool { return broker.Connections() == idleClients }, time.Minute, 10*time.Millisecond)

	return broker.Connections(), func() {
		closeClients()
		server.Close()
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = broker.Close(context.Background())
	}
}

func openIdleWebsockets(b *testing.B, serverURL string) func() {
	b.Helper()

	url := "ws" + strings.TrimPrefix(serverURL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath
	conns := make([]*websocket.Conn, 0, idleClients)

	for range idleClients {
		conn, resp, err := (&websocket.Dialer{HandshakeTimeout: 30 * time.Second}).DialContext(b.Context(), url, nil)
		require.NoError(b, err)
		require.NoError(b, resp.Body.Close())

		conns = append(conns, conn)
	}

	return func() {
		for _, conn := range conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	}
}

// openIdleSSE opens the stream with a bare connection and a hand-written request, and reads nothing of the answer.
func openIdleSSE(b *testing.B, serverURL string) func() {
	b.Helper()

	address := strings.TrimPrefix(serverURL, fixtures.KindHTTP)
	address = strings.TrimPrefix(address, "://")
	conns := make([]net.Conn, 0, idleClients)

	for range idleClients {
		conn, err := (&net.Dialer{Timeout: 30 * time.Second}).DialContext(b.Context(), "tcp", address)
		require.NoError(b, err)

		conns = append(conns, conn)

		_, err = io.WriteString(conn, "GET /stream/v1/sse/flag/change HTTP/1.1\r\nHost: "+address+"\r\n\r\n")
		require.NoError(b, err)
	}

	return func() {
		for _, conn := range conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	}
}
