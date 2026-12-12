package api_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const loggersBuiltMetric = "semaphore_http_request_loggers_built_total"

// loggersBuilt reads the counter of the request loggers that the logging middleware built.
func loggersBuilt(t *testing.T, registry *prometheus.Registry) float64 {
	t.Helper()

	families, err := registry.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == loggersBuiltMetric {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	require.Fail(t, "the counter is not registered", loggersBuiltMetric)

	return 0
}

// TestServer_RequestLoggersBuilt: a request builds its request logger the first time its code asks for it. A request
// that logs nothing builds none: an evaluation, a probe, and a request that the access log writes a line for (the
// access log writes through a handler of its own, not through the request logger). A handler that asks for the logger
// builds exactly one when it writes a record: the event collector for the debug record of the events it did not take
// as they were, the SSE stream for its debug record of a connecting client. At the default level both records are
// dropped and the level is asked of the logger of the relay, so they build none.
func TestServer_RequestLoggersBuilt(t *testing.T) {
	t.Parallel()

	const collectorBody = `{"meta":{"app":"x"},"events":[{"kind":"feature","contextKind":"user","userKey":"u",` +
		`"creationDate":1,"key":"test-flag","variation":"True","value":true,"default":false}]}`

	const millisBody = `{"meta":{"app":"x"},"events":[{"kind":"feature","contextKind":"user","userKey":"u",` +
		`"creationDate":1700000000000,"key":"test-flag","variation":"True","value":true,"default":false}]}`

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		level      slog.Level
		wantStatus int
		wantBuilt  float64
	}{
		{
			name: "evaluation", method: http.MethodPost, path: v1Allflags, body: flagBody,
			wantStatus: http.StatusOK, wantBuilt: 0,
		},
		{name: "health probe", method: http.MethodGet, path: healthPath, wantStatus: http.StatusOK, wantBuilt: 0},
		{name: "access log line", method: http.MethodGet, path: nope, wantStatus: http.StatusNotFound, wantBuilt: 0},
		{
			name: "event collector", method: http.MethodPost, path: v1DataCollector, body: collectorBody,
			wantStatus: http.StatusOK, wantBuilt: 0,
		},
		{
			name: "event collector, record dropped", method: http.MethodPost, path: v1DataCollector, body: millisBody,
			wantStatus: http.StatusOK, wantBuilt: 0,
		},
		{
			name: "event collector, record written", level: slog.LevelDebug, method: http.MethodPost,
			path: v1DataCollector, body: millisBody, wantStatus: http.StatusOK, wantBuilt: 1,
		},
		{
			name: "event stream", method: http.MethodGet, path: "/stream/v1/sse/flag/change",
			wantStatus: http.StatusOK, wantBuilt: 0,
		},
		{
			name: "event stream, record written", level: slog.LevelDebug, method: http.MethodGet,
			path: "/stream/v1/sse/flag/change", wantStatus: http.StatusOK, wantBuilt: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, _ := slogutil.NewObserver(tt.level)
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics, SSEService: emptySSE{}}, logger)

			require.InDelta(t, 0, loggersBuilt(t, metrics.Registry), 0)

			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, strings.NewReader(tt.body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.InDelta(t, tt.wantBuilt, loggersBuilt(t, metrics.Registry), 0)
		})
	}
}
