package corehttp_test

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
)

const (
	ssePath          = "/stream/v1/sse/flag/change"
	wsPath           = "/stream/v1/ws/flag/change"
	bodyStreamCap    = `{"message":"Too many open streams, retry later"}` + "\n"
	bodyStreamUnauth = `{"message":"Unauthorized"}` + "\n"
)

// openStream connects to the SSE endpoint with the key in a header and returns the open response once the server sent
// its first bytes (the stream is registered then).
func openStream(t *testing.T, base, header, key string) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+ssePath, http.NoBody)
	require.NoError(t, err)
	req.Header.Set(header, key)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, ": connected\n", line)

	return resp
}

// A replica with a cap refuses the stream over it with 503 and a Retry-After, before the handler allocates anything;
// the refusal holds no slot, and a slot that a client gives back is taken by the next stream.
func TestStreamCap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		path           string
		header         string
		key            string
		wantStatus     int
		wantRetryAfter string
		wantBody       string
		wantRefused    uint64
	}{
		{
			name: "SSE over the cap with the key in X-API-Key", path: ssePath, header: "X-API-Key", key: tenantKey,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8", wantBody: bodyStreamCap, wantRefused: 1,
		},
		{
			name: "SSE over the cap with the key as a bearer token", path: ssePath, header: "Authorization",
			key: "Bearer " + tenantKey, wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8",
			wantBody: bodyStreamCap, wantRefused: 1,
		},
		{
			name: "the WebSocket shares the cap", path: wsPath, header: "X-API-Key", key: tenantKey,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8", wantBody: bodyStreamCap, wantRefused: 1,
		},
		{
			name: "a bad key is refused with 401 and takes no slot", path: ssePath,
			header: "X-API-Key", key: "wrong-key-0000", wantStatus: http.StatusUnauthorized, wantBody: bodyStreamUnauth,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{streamOpts: []stream.Option{
				stream.WithMaxStreams(1), stream.WithReconnectWindow(time.Second, 15*time.Second),
				stream.WithJitter(func() float64 { return 0.5 }),
			}})
			handler, _ := rig.chain(t)
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)

			first := openStream(t, server.URL, "X-API-Key", tenantKey)
			assert.Equal(t, 1, rig.streams.Limiter().Open())

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+tt.path, http.NoBody)
			require.NoError(t, err)
			req.Header.Set(tt.header, tt.key)

			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.Equal(t, tt.wantRetryAfter, resp.Header.Get("Retry-After"))
			assert.Equal(t, tt.wantBody, string(body))
			assert.Equal(t, 1, rig.streams.Limiter().Open(), "a refusal holds nothing")
			assert.Equal(t, tt.wantRefused,
				rig.streams.Limiter().Stats().Refused[stream.TransportSSE][stream.ReasonCap]+
					rig.streams.Limiter().Stats().Refused[stream.TransportWebsocket][stream.ReasonCap])

			// the client leaves: its slot is free before the handler returned, and the next stream takes it
			require.NoError(t, first.Body.Close())
			assert.Eventually(t, func() bool { return rig.streams.Limiter().Open() == 0 }, waitBound, time.Millisecond)

			second := openStream(t, server.URL, "X-API-Key", tenantKey)
			assert.Equal(t, 1, rig.streams.Limiter().Open())
			require.NoError(t, second.Body.Close())
		})
	}
}

// N+1 clients that connect together get N streams, and the one that did not gets a 503.
func TestStreamCapSimultaneous(t *testing.T) {
	t.Parallel()

	const (
		capacity = 5
		clients  = capacity + 1
	)

	rig := newV2With(t, &v2Options{streamOpts: []stream.Option{stream.WithMaxStreams(capacity)}})
	handler, _ := rig.chain(t)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	var (
		served, refused atomic.Int64
		start           = make(chan struct{})
		group           sync.WaitGroup
		opened          = make(chan *http.Response, clients)
	)

	for range clients {
		group.Go(func() {
			<-start

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+ssePath, http.NoBody)
			if !assert.NoError(t, err) {
				return
			}

			req.Header.Set("X-API-Key", tenantKey)

			resp, err := http.DefaultClient.Do(req)
			if !assert.NoError(t, err) {
				return
			}

			if resp.StatusCode == http.StatusServiceUnavailable {
				refused.Add(1)
				assert.NoError(t, resp.Body.Close())

				return
			}

			served.Add(1)
			opened <- resp
		})
	}

	close(start)
	group.Wait()
	close(opened)

	assert.Equal(t, int64(capacity), served.Load())
	assert.Equal(t, int64(1), refused.Load())
	assert.Equal(t, capacity, rig.streams.Limiter().Open())

	for resp := range opened {
		assert.NoError(t, resp.Body.Close())
	}

	assert.Eventually(t, func() bool { return rig.streams.Limiter().Open() == 0 }, waitBound, time.Millisecond)
}

// The cost of a stream that is refused for the cap: the headers and the constant body, nothing else.
func BenchmarkStreamCapRefusal(b *testing.B) {
	rig := newV2With(b, &v2Options{streamOpts: []stream.Option{
		stream.WithMaxStreams(1), stream.WithReconnectWindow(time.Second, 15*time.Second),
		stream.WithJitter(func() float64 { return 0.5 }),
	}})
	handler, _ := rig.chain(b)

	slot, _, ok := rig.streams.Limiter().Acquire(stream.TransportSSE)
	require.True(b, ok)
	b.Cleanup(slot.Release)

	req, err := http.NewRequestWithContext(b.Context(), http.MethodGet, ssePath, http.NoBody)
	require.NoError(b, err)

	req.Header.Set("X-API-Key", tenantKey)

	sink := &sinkWriter{header: http.Header{}}

	b.ReportAllocs()

	for b.Loop() {
		sink.reset()
		handler.ServeHTTP(sink, req)

		if sink.status != http.StatusServiceUnavailable {
			require.Equal(b, http.StatusServiceUnavailable, sink.status)
		}
	}
}
