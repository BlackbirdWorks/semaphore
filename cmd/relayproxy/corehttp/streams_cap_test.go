package corehttp_test

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	apiKeyHeader     = "X-Api-Key"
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

	resp, err := testClient(t).Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, ": connected\n", line)

	return resp
}

// simultaneousStreams connects clients streams together and returns how many were served and how many refused with 503.
func simultaneousStreams(t *testing.T, base string, clients int) (int, int) {
	t.Helper()

	type answer struct {
		err    error
		status int
	}

	var (
		start   = make(chan struct{})
		answers = make(chan answer, clients)
		group   sync.WaitGroup
	)

	for range clients {
		group.Go(func() {
			<-start

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+ssePath, http.NoBody)
			if err != nil {
				answers <- answer{err: err}

				return
			}

			req.Header.Set(apiKeyHeader, tenantKey)

			resp, err := testclient.New(t).Do(req)
			if err != nil {
				answers <- answer{err: err}

				return
			}

			// the streams that were served stay open until the test ends: they hold the slots
			t.Cleanup(func() { _ = resp.Body.Close() })

			answers <- answer{status: resp.StatusCode}
		})
	}

	close(start)
	group.Wait()
	close(answers)

	var served, refused int

	for got := range answers {
		require.NoError(t, got.err)

		if got.status == http.StatusServiceUnavailable {
			refused++

			continue
		}

		served++
	}

	return served, refused
}

// A replica with a cap refuses the stream over it with 503 and a Retry-After, before the handler allocates anything;
// the refusal holds no slot, and a slot that a client gives back is taken by the next stream. N+1 clients that connect
// together get N streams.
func TestStreams_Limiter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		path           string
		header         string
		key            string
		wantRetryAfter string
		wantBody       string
		wantStatus     int
		wantRefused    uint64
		max            int
		simultaneous   int
		wantServed     int
		wantRefusedNow int
	}{
		{
			name:           "SSE over the cap with the key in X-API-Key",
			path:           ssePath,
			header:         apiKeyHeader,
			key:            tenantKey,
			max:            1,
			wantStatus:     http.StatusServiceUnavailable,
			wantRetryAfter: "8",
			wantBody:       bodyStreamCap,
			wantRefused:    1,
		},
		{
			name: "SSE over the cap with the key as a bearer token", path: ssePath, header: "Authorization",
			max: 1, key: "Bearer " + tenantKey, wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8",
			wantBody: bodyStreamCap, wantRefused: 1,
		},
		{
			name: "the WebSocket shares the cap", path: wsPath, header: apiKeyHeader, key: tenantKey, max: 1,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "8", wantBody: bodyStreamCap, wantRefused: 1,
		},
		{
			name:       "a bad key is refused with 401 and takes no slot",
			path:       ssePath,
			header:     apiKeyHeader,
			key:        "wrong-key-0001",
			max:        1,
			wantStatus: http.StatusUnauthorized,
			wantBody:   bodyStreamUnauth,
		},
		{
			name: "N+1 clients that connect together get N streams", max: 5, simultaneous: 6,
			wantServed: 5, wantRefusedNow: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{streamOpts: []stream.Option{
				stream.WithMaxStreams(tt.max), stream.WithReconnectWindow(time.Second, 15*time.Second),
				stream.WithJitter(func() float64 { return 0.5 }),
			}})
			handler, _ := rig.chain(t)
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)

			if tt.simultaneous > 0 {
				served, refused := simultaneousStreams(t, server.URL, tt.simultaneous)
				assert.Equal(t, tt.wantServed, served)
				assert.Equal(t, tt.wantRefusedNow, refused)
				assert.Equal(t, tt.wantServed, rig.streams.Limiter().Open())

				return
			}

			first := openStream(t, server.URL, apiKeyHeader, tenantKey)
			assert.Equal(t, 1, rig.streams.Limiter().Open())

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+tt.path, http.NoBody)
			require.NoError(t, err)
			req.Header.Set(tt.header, tt.key)

			resp, err := testclient.New(t).Do(req)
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

			second := openStream(t, server.URL, apiKeyHeader, tenantKey)
			assert.Equal(t, 1, rig.streams.Limiter().Open())
			require.NoError(t, second.Body.Close())
		})
	}
}

// The cost of a stream that is refused for the cap: the headers and the constant body, nothing else.
func BenchmarkStreamCapRefusal(b *testing.B) {
	rig := newV2With(b, &v2Options{streamOpts: []stream.Option{
		stream.WithMaxStreams(1), stream.WithReconnectWindow(time.Second, 15*time.Second),
		stream.WithJitter(func() float64 { return 0.5 }),
	}})
	handler, _ := rig.chain(b)

	slot, _, ok := rig.streams.Limiter().Acquire(b.Context(), stream.TransportSSE)
	require.True(b, ok)
	b.Cleanup(slot.Release)

	req, err := http.NewRequestWithContext(b.Context(), http.MethodGet, ssePath, http.NoBody)
	require.NoError(b, err)

	req.Header.Set(apiKeyHeader, tenantKey)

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
