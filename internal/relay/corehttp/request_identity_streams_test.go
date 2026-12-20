package corehttp_test

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	pathSSE = "/stream/v1/sse/flag/change"
	pathWS  = "/stream/v1/ws/flag/change"
)

// TestRequestIdentity_Streams pins what a request to a change stream logs and traces (the flag set is added to its
// lines): refused, a server-sent events stream that the client closes after its first line, and a websocket that the
// client closes after the upgrade. The fixture is the output of the code before the request logger became lazy.
func TestRequestIdentity_Streams(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	rig := newV2With(t, &v2Options{tracer: provider})
	observer, logs := slogutil.NewObserver(slog.LevelDebug)
	done := make(chan struct{}, 1)

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	srv, err := corehttp.New(rig.core, &corehttp.Config{
		// no keep-alive ping can tick during the test: the close of the websocket always ends the same way
		Settings: &api.Settings{
			InProcessEvaluation:      true,
			MonitoringPort:           opsPort,
			WebsocketPingInterval:    time.Hour,
			Version:                  "",
			Mode:                     "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
			UnixSocketPath:           "",
			WebsocketAllowedOrigins:  nil,
			TLS:                      nil,
			MonitoringTLS:            nil,
			OfrepEventStream:         ofrep.EventStream{},
			Telemetry:                opentelemetry.Settings{},
			ValidateFlags:            semaphore.ValidateFlagsLimits{},
			EvaluationMaxBodyBytes:   0,
			CollectorMaxBodyBytes:    0,
			ConfigSyncMinInterval:    0,
			CollectorMaxEvents:       0,
			AllowContextDateTime:     false,
			DisableSSE:               false,
			DisableWebsocket:         false,
			Port:                     0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
		Streams:   rig.streams,
		Metrics:   metrics,
		Readiness: rig.ready,
		Logger:    observer,
	}, api.WithTracing(provider, tracing.New(provider, nil, nil).Propagator))
	require.NoError(t, err)

	// the signal is sent when the chain returned: the access line is written and the span is ended
	chain := srv.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chain.ServeHTTP(w, r)

		done <- struct{}{}
	}))
	t.Cleanup(server.Close)

	address := strings.TrimPrefix(server.URL, "http://")
	headers := http.Header{"X-Request-Id": {identityRequestID}, "User-Agent": {"identity-test"},
		"Traceparent": {"00-" + identityTraceID + "-00f067aa0e0e0e0e-01"}}

	tests := []struct {
		name string
		path string
		// lines is the number of lines of the answer to read before the client leaves: none reads it to its end.
		lines     int
		websocket bool
	}{
		{name: "sse wrong key", path: pathSSE + "?apiKey=wrong"},
		{name: "sse missing key", path: pathSSE},
		{name: "sse open", path: pathSSE + "?apiKey=" + tenantKey, lines: 1},
		{name: "ws wrong key", path: pathWS + "?apiKey=wrong"},
		{name: "ws open", path: pathWS + "?apiKey=" + tenantKey, websocket: true},
	}

	var got strings.Builder

	for _, tt := range tests {
		before := len(logs.All())

		var status int

		if tt.websocket {
			status = identityWebsocket(t, server.URL+tt.path, headers)
		} else {
			status = identityGet(t, server.URL+tt.path, headers, tt.lines)
		}

		<-done

		fmt.Fprintf(&got, "== %s: %d\n", tt.name, status)
		_, _ = got.WriteString(identityRender(logs.All()[before:], nil))
	}

	// the span of a stream ends after its access line: the server waits for every request, then the spans are read,
	// in the order the requests started
	server.Close()

	spans := sink.Ended()
	slices.SortFunc(spans, func(a, b sdktrace.ReadOnlySpan) int { return a.StartTime().Compare(b.StartTime()) })

	_, _ = got.WriteString("== spans\n")
	_, _ = got.WriteString(identityRender(nil, spans))

	out := strings.ReplaceAll(got.String(), address, "<address>")
	out = strings.ReplaceAll(out, url.QueryEscape(address), "<address>")

	fixture.Assert(t, fixturesFS, "request_identity_streams.txt", out)
}

// identityGet sends a GET and reads the lines of the answer that it wants (none: the answer is read to its end).
func identityGet(t *testing.T, target string, headers http.Header, lines int) int {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	require.NoError(t, err)

	req.Header = headers.Clone()

	resp, err := testClient(t).Do(req)
	require.NoError(t, err)

	defer func() { assert.NoError(t, resp.Body.Close()) }()

	scanner := bufio.NewScanner(resp.Body)
	for range lines {
		require.True(t, scanner.Scan(), "the stream did not open")
	}

	if lines == 0 {
		for scanner.Scan() {
		}
	}

	return resp.StatusCode
}

// identityWebsocket opens the change stream of a websocket and closes it from the client.
func identityWebsocket(t *testing.T, target string, headers http.Header) int {
	t.Helper()

	target = "ws" + strings.TrimPrefix(target, "http")

	conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, headers)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, conn.WriteMessage(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))

	for readErr := error(nil); readErr == nil; {
		_, _, readErr = conn.ReadMessage()
	}

	require.NoError(t, conn.Close())

	return resp.StatusCode
}

// TestWebsocket_CleanCloseEndsTheKeepAliveTheSameWay checks that a client that closes its websocket ends the
// keep-alive loop with one line, whatever the interval: a tick that is ready when the close handshake finishes does
// not turn a clean close into a failed ping.
func TestWebsocket_CleanCloseEndsTheKeepAliveTheSameWay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		interval time.Duration
	}{
		{name: "a tick every nanosecond", interval: time.Nanosecond},
		{name: "no tick", interval: time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			observer, logs := slogutil.NewObserver(slog.LevelDebug)
			done := make(chan struct{}, 1)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			srv, err := corehttp.New(rig.core, &corehttp.Config{
				Settings: &api.Settings{
					MonitoringPort:           opsPort,
					WebsocketPingInterval:    tt.interval,
					Version:                  "",
					Mode:                     "",
					Host:                     "",
					MonitoringHost:           nil,
					UnixSocketMode:           nil,
					UnixSocketPath:           "",
					WebsocketAllowedOrigins:  nil,
					TLS:                      nil,
					MonitoringTLS:            nil,
					OfrepEventStream:         ofrep.EventStream{},
					Telemetry:                opentelemetry.Settings{},
					ValidateFlags:            semaphore.ValidateFlagsLimits{},
					EvaluationMaxBodyBytes:   0,
					CollectorMaxBodyBytes:    0,
					ConfigSyncMinInterval:    0,
					CollectorMaxEvents:       0,
					InProcessEvaluation:      false,
					AllowContextDateTime:     false,
					DisableSSE:               false,
					DisableWebsocket:         false,
					Port:                     0,
					EnableH2C:                false,
					Debug:                    false,
					Swagger:                  false,
					Pprof:                    false,
					ExposeLegacyMetrics:      false,
					DisableVersionHeader:     false,
					DisableSemaphoreMetadata: false,
				},
				Streams: rig.streams, Metrics: metrics, Readiness: rig.ready, Logger: observer,
			})
			require.NoError(t, err)

			chain := srv.Handler()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				chain.ServeHTTP(w, r)

				done <- struct{}{}
			}))
			t.Cleanup(server.Close)

			identityWebsocket(t, server.URL+pathWS+"?apiKey="+tenantKey, http.Header{})
			<-done

			assert.Len(t, logs.FilterMessage("stopping ping pong loop").All(), 1)
			// the connection service logs the close of the connection once, the keep-alive loop adds none
			assert.Len(t, logs.FilterMessage("closing websocket connection").All(), 1)
		})
	}
}
