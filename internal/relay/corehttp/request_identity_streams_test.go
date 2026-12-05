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

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	pathSSE = "/stream/v1/sse/flag/change"
	pathWS  = "/stream/v1/ws/flag/change"
)

// accessSignal forwards the records to the handler it wraps and tells when the access line of a request was written:
// the line is the last of a request, written after its handler returned, so a test that waits for it sees them all.
type accessSignal struct {
	slog.Handler

	done chan struct{}
}

func (h *accessSignal) Handle(ctx context.Context, record slog.Record) error {
	err := h.Handler.Handle(ctx, record)

	switch record.Message {
	case "Success", "Client error", "Server error", "Redirection":
		h.done <- struct{}{}
	}

	if err != nil {
		return fmt.Errorf("observer: %w", err)
	}

	return nil
}

func (h *accessSignal) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &accessSignal{Handler: h.Handler.WithAttrs(attrs), done: h.done}
}

func (h *accessSignal) WithGroup(name string) slog.Handler {
	return &accessSignal{Handler: h.Handler.WithGroup(name), done: h.done}
}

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
	done := make(chan struct{}, 8)
	logger := slog.New(&accessSignal{Handler: observer.Handler(), done: done})

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	srv, err := corehttp.New(rig.core, &corehttp.Config{
		Settings: &api.Settings{MonitoringPort: opsPort}, Streams: rig.streams, Metrics: metrics,
		Readiness: rig.ready, Logger: logger,
	}, api.WithTracing(provider, tracing.New(provider, nil, nil).Propagator))
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	address := strings.TrimPrefix(ts.URL, "http://")
	headers := http.Header{"X-Request-Id": {identityRequestID}, "User-Agent": {"identity-test"},
		"Traceparent": {"00-" + identityTraceID + "-00f067aa0e0e0e0e-01"}}

	tests := []struct {
		run  func(t *testing.T) int
		name string
	}{
		{name: "sse wrong key", run: func(t *testing.T) int { return identityGet(t, ts.URL+pathSSE+"?apiKey=wrong", headers, 0) }},
		{name: "sse missing key", run: func(t *testing.T) int { return identityGet(t, ts.URL+pathSSE, headers, 0) }},
		{name: "sse open", run: func(t *testing.T) int { return identityGet(t, ts.URL+pathSSE+"?apiKey="+tenantKey, headers, 1) }},
		{name: "ws wrong key", run: func(t *testing.T) int { return identityGet(t, ts.URL+pathWS+"?apiKey=wrong", headers, 0) }},
		{name: "ws open", run: func(t *testing.T) int { return identityWebsocket(t, ts.URL, headers) }},
	}

	var got strings.Builder

	for _, tt := range tests {
		before := len(logs.All())
		status := tt.run(t)

		<-done

		fmt.Fprintf(&got, "== %s: %d\n", tt.name, status)
		got.WriteString(identityRender(logs.All()[before:], nil))
	}

	// the span of a stream ends after its access line: the server waits for every request, then the spans are read,
	// in the order the requests started
	ts.Close()

	spans := sink.Ended()
	slices.SortFunc(spans, func(a, b sdktrace.ReadOnlySpan) int { return a.StartTime().Compare(b.StartTime()) })

	got.WriteString("== spans\n")
	got.WriteString(identityRender(nil, spans))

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
func identityWebsocket(t *testing.T, base string, headers http.Header) int {
	t.Helper()

	target := "ws" + strings.TrimPrefix(base, "http") + pathWS + "?apiKey=" + tenantKey

	conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, headers)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, conn.WriteMessage(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))

	for {
		if _, _, readErr := conn.ReadMessage(); readErr != nil {
			break
		}
	}

	require.NoError(t, conn.Close())

	return resp.StatusCode
}
