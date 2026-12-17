package api_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const callerTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"

// A request for a path of observability.tracing.skipPaths starts no trace: no server span and no span below it, also
// for a trusted caller that sends a traceparent; the next path is traced, the access log line and the request metric
// of the skipped request are there.
func TestServer_SkipTracePaths(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		skip      []string
		path      string
		ops       bool
		trusted   bool
		wantSpans bool
	}{
		{name: "root on the main port", skip: []string{"/"}, path: "/"},
		{name: "the next path is traced", skip: []string{"/"}, path: "/nothing", wantSpans: true},
		{name: "exact does not match below", skip: []string{"/"}, path: v1Allflags, wantSpans: true},
		{name: "no setting traces the root", path: "/", wantSpans: true},
		{name: "an evaluation endpoint is traced with its handler span", path: v1Allflags, wantSpans: true},
		{name: "an evaluation endpoint, no handler span either", skip: []string{v1Allflags}, path: v1Allflags},
		{name: "prefix", skip: []string{"/v1/*"}, path: v1Allflags},
		{name: "prefix does not match its parent", skip: []string{"/v1/*"}, path: "/v1", wantSpans: true},
		{name: "a doubled slash is the cleaned path", skip: []string{"/"}, path: "//"},
		{name: "wins over a trusted caller", skip: []string{"/"}, path: "/", trusted: true},
		{name: "a trusted caller joins on other paths", skip: []string{"/"}, path: "/nothing", trusted: true, wantSpans: true},
		{name: "ops port admin path", skip: []string{adminV1Flags}, path: adminV1Flags, ops: true},
		{name: "ops port admin prefix", skip: []string{"/admin/*"}, path: adminV1Flags, ops: true, trusted: true},
		{name: "ops port admin traced otherwise", skip: []string{"/other"}, path: adminV1Flags, ops: true, wantSpans: true},
		{name: "ops port a path that is never traced", skip: []string{"/info"}, path: info, ops: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			conf := testConfig(t)
			conf.settings.MonitoringPort = 1
			conf.settings.Telemetry.SkipPaths = tt.skip
			conf.settings.Telemetry.TrustedCaller = tt.trusted
			conf.keys = mock.Keys{Evaluation: []string{evalKey}, Admin: []string{adminKey}}
			conf.flags = newDefaultFlags(t, nil)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger,
				api.WithTracing(provider, propagation.TraceContext{}))

			handler := srv.Handler()
			if tt.ops {
				handler = srv.OpsHandler()
			}

			body, key := `{"evaluationContext":{"key":"u"}}`, evalKey
			if tt.ops {
				body, key = `{"test-flag":{"variations":{"a":1},"defaultRule":{"variation":"a"}}}`, adminKey
			}

			req := httptest.NewRequestWithContext(
				t.Context(), http.MethodPost, "http://localhost"+tt.path, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Traceparent", traceparent)
			req.Header.Set("X-Api-Key", key)

			handler.ServeHTTP(httptest.NewRecorder(), req)

			if tt.wantSpans {
				assert.NotEmpty(t, serverSpans(recorder), "the request is traced")

				if tt.path == v1Allflags {
					assert.Greater(t, len(recorder.Ended()), len(serverSpans(recorder)), "the handler starts a span")
				}

			} else {
				assert.Empty(t, recorder.Ended(), "no span at all: no server span and no span of a handler")
				assert.Empty(t, recorder.Started(), "no span was even started")
			}

			if tt.wantSpans && tt.trusted {
				assert.Equal(t, callerTraceID, serverSpans(recorder)[0].SpanContext().TraceID().String())
			}

			if tt.ops {
				return
			}

			// the access log and the request metric do not depend on the setting
			accessLines := logs.FilterMessage("Success").Len() + logs.FilterMessage("Client error").Len() +
				logs.FilterMessage("Redirection").Len() + logs.FilterMessage("Server error").Len()
			assert.Equal(t, 1, accessLines, "access log lines")
			assert.Positive(t, requestsCounted(t, metrics), "the request metric")
		})
	}
}

// requestsCounted is the number of requests that the HTTP metrics counted.
func requestsCounted(t *testing.T, metrics *metric.Metrics) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)

	var total float64

	for _, family := range families {
		if !strings.HasSuffix(family.GetName(), "requests_total") {
			continue
		}

		for _, m := range family.GetMetric() {
			total += m.GetCounter().GetValue()
		}
	}

	return total
}
