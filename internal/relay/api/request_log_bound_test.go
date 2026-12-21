package api_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	hostileLong   = 300_000
	hostileHeader = 60_000
	// maxLineBytes is the bound of every log record of a refused request: the sum of the sizes of its key and its
	// values, the message included.
	maxLineBytes  = 12 * 1024
	cutMarker     = "[cut: "
	hostileSSEURL = "/stream/v1/sse/flag/change"
	versionValue  = "1.2.3"
)

// recordSize is the size of a captured record: the message, the keys and the text of the values.
func recordSize(e slogutil.Entry) int {
	size := len(e.Message)
	for _, a := range e.Attrs {
		size += len(a.Key) + len(a.Value.Resolve().String())
	}

	return size
}

// recordsBounded asserts that every record is small and says if one carries the cut marker.
func recordsBounded(t *testing.T, entries []slogutil.Entry) bool {
	t.Helper()

	cut := false

	for _, entry := range entries {
		assert.Less(t, recordSize(entry), maxLineBytes, "record %q", entry.Message)

		for _, a := range entry.Attrs {
			cut = cut || strings.Contains(a.Value.Resolve().String(), cutMarker)
		}
	}

	return cut
}

// labelsBounded asserts that no metric label value is long.
func labelsBounded(t *testing.T, registry *prometheus.Registry) {
	t.Helper()

	families, err := registry.Gather()
	require.NoError(t, err)

	for _, family := range families {
		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				assert.Less(t, len(label.GetValue()), 1024, "label %s of %s", label.GetName(), family.GetName())
			}
		}
	}
}

// TestServer_RefusedRequestLogLineIsBounded: whatever a caller without a valid key puts in its request, every record
// that the request makes stays under a small size, and a value that was cut says so (the marker holds its full
// length). The metric labels never carry the raw value either.
func TestServer_RefusedRequestLogLineIsBounded(t *testing.T) {
	t.Parallel()

	long := func(n int) string { return strings.Repeat("x", n) }

	tests := []struct {
		headers    map[string]string
		name       string
		method     string
		target     string
		host       string
		wantStatus int
		wantCut    bool
	}{
		{name: "path", method: http.MethodGet, target: "/" + long(hostileLong), wantStatus: 404, wantCut: true},
		{
			name: "path and query", method: http.MethodGet, target: "/nope?q=" + long(hostileLong),
			wantStatus: 404, wantCut: true,
		},
		{
			name:       "host header",
			method:     http.MethodGet,
			target:     nope,
			host:       long(hostileHeader),
			wantStatus: 404,
			wantCut:    true,
		},
		{
			name: "user agent", method: http.MethodGet, target: nope,
			headers: map[string]string{"User-Agent": long(hostileHeader)}, wantStatus: 404, wantCut: true,
		},
		{
			name: "referer", method: http.MethodGet, target: nope,
			headers: map[string]string{"Referer": long(hostileHeader)}, wantStatus: 404,
		},
		{
			name: "request id", method: http.MethodGet, target: nope,
			headers: map[string]string{"X-Request-Id": long(hostileHeader)}, wantStatus: 404,
		},
		{
			name: "traceparent", method: http.MethodGet, target: nope,
			headers: map[string]string{"Traceparent": long(hostileHeader)}, wantStatus: 404,
		},
		{
			name: "wrong key in the header", method: http.MethodPost, target: v1Allflags,
			headers: map[string]string{apiKeyHeader: long(hostileHeader)}, wantStatus: 401,
		},
		{
			name: "wrong key in the authorization header", method: http.MethodPost, target: v1Allflags,
			headers: map[string]string{"Authorization": "Bearer " + long(hostileHeader)}, wantStatus: 401,
		},
		{
			name: "wrong key in the query of a stream", method: http.MethodGet,
			target:     hostileSSEURL + "?apiKey=" + long(hostileLong), // redacted, then short
			wantStatus: 401,
		},
	}

	for _, tt := range tests {
		for _, level := range []slog.Level{slog.LevelInfo, slog.LevelDebug} {
			t.Run(tt.name+" "+level.String(), func(t *testing.T) {
				t.Parallel()

				metrics, err := metric.NewMetrics()
				require.NoError(t, err)

				logger, logs := slogutil.NewObserver(level)
				conf := testConfig(t)
				conf.flags = newDefaultFlags(t, nil)
				conf.keys = relaymock.Keys{Evaluation: []string{evalKey}}
				srv := newTestServer(t, conf, &service.Services{Metrics: metrics, SSEService: emptySSE{}}, logger)

				req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.target, strings.NewReader("{}"))
				for name, value := range tt.headers {
					req.Header.Set(name, value)
				}

				if tt.host != "" {
					req.Host = tt.host
				}

				rec := httptest.NewRecorder()
				srv.Handler().ServeHTTP(rec, req)
				require.Equal(t, tt.wantStatus, rec.Code)

				// a refused key and an unknown path are logged at the debug level only
				logged := (tt.wantStatus != http.StatusUnauthorized && tt.wantStatus != http.StatusNotFound) ||
					level == slog.LevelDebug
				assert.Equal(t, tt.wantCut && logged, recordsBounded(t, logs.All()), logs.Dump())
				labelsBounded(t, metrics.Registry)
			})
		}
	}
}

// TestServer_RefusedRequestSpanIsBounded: the span of a refused request does not carry the whole path, query or host
// either.
func TestServer_RefusedRequestSpanIsBounded(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", hostileLong)

	tests := []struct {
		name   string
		target string
		host   string
	}{
		{name: "span path", target: "/" + long},
		{name: "span query", target: "/nope?q=" + long},
		{name: "span host", target: nope, host: long},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			logger, _ := slogutil.NewObserver(slog.LevelInfo)
			srv := newTestServer(t, conf, &service.Services{}, logger,
				api.WithTracing(provider, propagation.TraceContext{}))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.target, http.NoBody)
			if tt.host != "" {
				req.Host = tt.host
			}

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			require.Equal(t, http.StatusNotFound, rec.Code)

			spans := recorder.Ended()
			require.NotEmpty(t, spans)

			for _, span := range spans {
				assert.Less(t, len(span.Name()), maxLineBytes, "span name")

				for _, kv := range span.Attributes() {
					assert.Less(t, len(kv.Value.String()), maxLineBytes, "span attribute %s", kv.Key)
				}
			}
		})
	}
}

// TestServer_VersionHeaderOfTheMainListener: the version headers are sent on every answer of the main listener unless
// the setting turns them off; then none is sent, the refusals and the not-found answers included.
func TestServer_VersionHeaderOfTheMainListener(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		method     string
		target     string
		key        string
		wantStatus int
		disable    bool
		wantSent   bool
	}{
		{
			name:       "on, evaluation",
			method:     http.MethodPost,
			target:     v1Allflags,
			key:        evalKey,
			wantStatus: 200,
			wantSent:   true,
		},
		{
			name:       "on, refused key",
			method:     http.MethodPost,
			target:     v1Allflags,
			key:        "wrong",
			wantStatus: 401,
			wantSent:   true,
		},
		{name: "on, unknown path", method: http.MethodGet, target: nope, wantStatus: 404, wantSent: true},
		{
			name:       "off, evaluation",
			disable:    true,
			method:     http.MethodPost,
			target:     v1Allflags,
			key:        evalKey,
			wantStatus: 200,
		},
		{
			name:       "off, refused key",
			disable:    true,
			method:     http.MethodPost,
			target:     v1Allflags,
			key:        "wrong",
			wantStatus: 401,
		},
		{name: "off, unknown path", disable: true, method: http.MethodGet, target: nope, wantStatus: 404},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, _ := slogutil.NewObserver(slog.LevelInfo)
			conf := testConfig(t)
			conf.settings.Version = versionValue
			conf.settings.DisableVersionHeader = tt.disable
			conf.flags = newDefaultFlags(t, nil)
			conf.keys = relaymock.Keys{Evaluation: []string{evalKey}}
			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger)

			got := serve(t, srv.Handler(), tt.method, tt.target, flagBody, map[string]string{
				apiKeyHeader: tt.key, protocol.HeaderContentType: protocol.MIMEApplicationJSON,
			})

			require.Equal(t, tt.wantStatus, got.status)

			for _, name := range []string{middleware.VersionHeaderName, middleware.LegacyVersionHeaderName} {
				if tt.wantSent {
					assert.Equal(t, versionValue, got.header.Get(name), name)
				} else {
					assert.Empty(t, got.header.Values(name), name)
				}
			}
		})
	}
}

// TestServer_NotFoundLogLevel: the 404 of a path that no route serves is logged at the debug level (a caller without
// a key picks the path, so a warning each would let it flood the log); the client error of a real route, the 404 of an
// unknown flag included, keeps the warn level.
func TestServer_NotFoundLogLevel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		method     string
		target     string
		wantStatus int
		wantLevel  slog.Level
	}{
		{name: "unmatched path", method: http.MethodGet, target: nope, wantStatus: 404, wantLevel: slog.LevelDebug},
		{
			name: "unmatched deep path", method: http.MethodGet, target: "/a/b/c?q=1",
			wantStatus: 404, wantLevel: slog.LevelDebug,
		},
		{
			name: "unknown flag of a real route", method: http.MethodPost, target: ofrepEvaluateNope,
			wantStatus: 404, wantLevel: slog.LevelWarn,
		},
		{
			name: "bad body of a real route", method: http.MethodPost, target: v1Allflags,
			wantStatus: 400, wantLevel: slog.LevelWarn,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			conf.keys = relaymock.Keys{Evaluation: []string{evalKey}}
			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger)

			body := `{"context":{"targetingKey":"user-1"}}`
			if tt.wantStatus == http.StatusBadRequest {
				body = "{"
			}

			got := serve(t, srv.Handler(), tt.method, tt.target, body, map[string]string{
				apiKeyHeader: evalKey, protocol.HeaderContentType: protocol.MIMEApplicationJSON,
			})
			require.Equal(t, tt.wantStatus, got.status)

			var levels []slog.Level

			for _, e := range logs.All() {
				if e.Message == "Client error" {
					levels = append(levels, e.Level)
				}
			}

			assert.Equal(t, []slog.Level{tt.wantLevel}, levels, logs.Dump())
		})
	}
}
