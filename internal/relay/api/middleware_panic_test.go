package api_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const netHTTPPanicPrefix = "http: panic serving"

// panicOnLog is a log handler that panics when it is asked about a level from info to below error while it is
// armed: the middleware that log through it (the request logger, the access log) panic with it, outside the
// recovery of the handlers.
type panicOnLog struct {
	slog.Handler

	armed *atomic.Bool
}

// emptySSE is a stream service that answers 200 with nothing.
type emptySSE struct{ stream.SSEService }

func (h panicOnLog) Enabled(ctx context.Context, level slog.Level) bool {
	if level >= slog.LevelInfo && level < slog.LevelError && h.armed.Load() {
		panic("boom")
	}

	return h.Handler.Enabled(ctx, level)
}

func (h panicOnLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	return panicOnLog{Handler: h.Handler.WithAttrs(attrs), armed: h.armed}
}

func (h panicOnLog) WithGroup(name string) slog.Handler {
	return panicOnLog{Handler: h.Handler.WithGroup(name), armed: h.armed}
}

func (emptySSE) ServeHTTP(http.ResponseWriter, *http.Request) {}

func (emptySSE) ServeKeyed(http.ResponseWriter, *http.Request, string, func() bool) {}

// panicSeries returns the count of every series of the panics counter, keyed by listener.
func panicSeries(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()

	families, err := registry.Gather()
	require.NoError(t, err)

	out := map[string]float64{}

	for _, family := range families {
		if family.GetName() != panicsMetric {
			continue
		}

		for _, series := range family.GetMetric() {
			for _, label := range series.GetLabel() {
				if label.GetName() == "listener" {
					out[label.GetValue()] = series.GetCounter().GetValue()
				}
			}
		}
	}

	return out
}

// TestServer_MiddlewarePanicKeepsServing documents what a panic inside a middleware (here the request logger, through
// a log handler that panics) does: there is no guard around the chain, so net/http ends that connection (the client
// gets no answer) and logs it once, at the error level, through the server error log; the relay keeps serving and the
// next request on a new connection is answered. Nothing is counted by the handler panic counter.
func TestServer_MiddlewarePanicKeepsServing(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	base, logs := slogutil.NewObserver(slog.LevelDebug)
	armed := &atomic.Bool{}
	conf := testConfig(t)
	conf.flags = newDefaultFlags(t, nil)
	srv := newTestServer(t, conf, &service.Services{Metrics: metrics, SSEService: emptySSE{}},
		slog.New(panicOnLog{Handler: base.Handler(), armed: armed}))

	server := httptest.NewUnstartedServer(srv.Handler())
	// the server of the relay routes its error log into slog the same way
	server.Config.ErrorLog = slog.NewLogLogger(base.Handler(), slog.LevelError)
	server.Start()
	t.Cleanup(server.Close)

	client := testclient.New(t)
	get := func(path string) (*http.Response, error) {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, http.NoBody)
		require.NoError(t, reqErr)

		return client.Do(req)
	}

	armed.Store(true)

	// a route that rejects the request (400, no websocket upgrade): the access log writes it at the warning level,
	// after the handlers, outside the recovery
	resp, err := get("/ws/v1/flag/change")
	if err == nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()
	}

	require.Error(t, err, "the connection of the panicking request ends")

	armed.Store(false)

	records := logs.FilterMessageSnippet(netHTTPPanicPrefix).All()
	require.Len(t, records, 1)
	assert.Equal(t, slog.LevelError, records[0].Level)

	resp, err = get(streamV1Sse)
	require.NoError(t, err, "the next request, on a new connection, is served")

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, map[string]float64{nameAPI: 0, nameOps: 0}, panicSeries(t, metrics.Registry))
}
