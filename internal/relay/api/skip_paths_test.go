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
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const v1Prefix = "/v1/*"

const callerTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"

const (
	skipEvalBody     = `{"evaluationContext":{"key":"u"}}`
	skipValidateBody = `{"test-flag":{"variations":{"a":1},"defaultRule":{"variation":"a"}}}`
)

// skipRow is one request against a server with a skip list.
type skipRow struct {
	name      string
	path      string
	skip      []string
	ops       bool
	trusted   bool
	wantSpans bool
}

// serve sends the request of the row to the server it describes and returns the recorder of its spans, the log
// observer and the metrics.
func (r *skipRow) serve(t *testing.T) (*tracetest.SpanRecorder, *slogutil.ObservedLogs, *metric.Metrics) {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(tracing.NewSuppressFilter(recorder)))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	conf := testConfig(t)
	conf.settings.MonitoringPort = 1
	conf.settings.Telemetry.SkipPaths = r.skip
	conf.settings.Telemetry.TrustedCaller = r.trusted
	conf.keys = relaymock.Keys{Evaluation: []string{evalKey}, Admin: []string{adminKey}}
	conf.flags = newDefaultFlags(t, nil)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger,
		api.WithTracing(provider, propagation.TraceContext{}))

	handler, body, key := srv.Handler(), skipEvalBody, evalKey
	if r.ops {
		handler, body, key = srv.OpsHandler(), skipValidateBody, adminKey
	}

	req := httptest.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		"http://localhost"+r.path,
		strings.NewReader(body),
	)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Traceparent", traceparent)
	req.Header.Set("X-Api-Key", key)

	handler.ServeHTTP(httptest.NewRecorder(), req)

	return recorder, logs, metrics
}

// assertSpans checks that the request is traced, with the span of its handler and the trace of a trusted caller, or
// that no span of it was exported.
func (r *skipRow) assertSpans(t *testing.T, recorder *tracetest.SpanRecorder) {
	t.Helper()

	if !r.wantSpans {
		// the recorder sits behind the suppression filter, which drops the start and the end of a suppressed span, so
		// the ended spans are the ones that an exporter would get
		assert.Empty(t, recorder.Ended(), "no span at all: no server span and no span of a handler")

		return
	}

	servers := serverSpans(recorder)
	require.NotEmpty(t, servers, "the request is traced")

	if r.path == v1Allflags {
		assert.Greater(t, len(recorder.Ended()), len(servers), "the handler starts a span")
	}

	if r.trusted {
		assert.Equal(t, callerTraceID, servers[0].SpanContext().TraceID().String())
	}
}

// A request for a path of observability.tracing.skipPaths starts no trace: no server span and no span below it, also
// for a trusted caller that sends a traceparent; the next path is traced, the access log line and the request metric
// of the skipped request are there.
func TestServer_SkipTracePaths(t *testing.T) {
	t.Parallel()

	tests := []skipRow{
		{name: "root on the main port", skip: []string{"/"}, path: "/"},
		{name: "the next path is traced", skip: []string{"/"}, path: "/nothing", wantSpans: true},
		{name: "exact does not match below", skip: []string{"/"}, path: v1Allflags, wantSpans: true},
		{name: "no setting traces the root", path: "/", wantSpans: true},
		{name: "an evaluation is traced with its handler span", path: v1Allflags, wantSpans: true},
		{name: "an evaluation skipped, no handler span either", skip: []string{v1Allflags}, path: v1Allflags},
		{name: "prefix", skip: []string{v1Prefix}, path: v1Allflags},
		{name: "prefix does not match its parent", skip: []string{v1Prefix}, path: "/v1", wantSpans: true},
		{name: "a doubled slash is the cleaned path", skip: []string{"/"}, path: "//"},
		// the router sees an encoded slash as data of its segment: one segment, no route of /v1/ below it
		{
			name:      "encoded slash is not a separator for a prefix",
			skip:      []string{v1Prefix},
			path:      "/v1%2Fallflags",
			wantSpans: true,
		},
		{
			name:      "encoded slash is not a separator for an exact",
			skip:      []string{v1Allflags},
			path:      "/v1%2fallflags",
			wantSpans: true,
		},
		{name: "encoded slash alone is a segment, not the root", skip: []string{"/"}, path: "/%2F", wantSpans: true},
		{name: "an encoded letter is the letter", skip: []string{v1Allflags}, path: "/v%31/%61llflags"},
		{name: "dot segments are cleaned", skip: []string{v1Allflags}, path: "/v1/./allflags"},
		{name: "parent segments are cleaned", skip: []string{v1Allflags}, path: "/a/../v1/allflags"},
		{name: "trailing slash is another path", skip: []string{v1Allflags}, path: v1Allflags + "/", wantSpans: true},
		{name: "trailing slash and a prefix", skip: []string{v1Prefix}, path: v1Allflags + "/"},
		{name: "wins over a trusted caller", skip: []string{"/"}, path: "/", trusted: true},
		{
			name:      "a trusted caller joins on other paths",
			skip:      []string{"/"},
			path:      "/nothing",
			trusted:   true,
			wantSpans: true,
		},
		{name: "ops port admin path", skip: []string{adminV1Flags}, path: adminV1Flags, ops: true},
		{name: "ops port admin prefix", skip: []string{"/admin/*"}, path: adminV1Flags, ops: true, trusted: true},
		{
			name:      "ops port admin traced otherwise",
			skip:      []string{"/other"},
			path:      adminV1Flags,
			ops:       true,
			wantSpans: true,
		},
		{name: "ops port a path that is never traced", skip: []string{info}, path: info, ops: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder, logs, metrics := tt.serve(t)

			tt.assertSpans(t, recorder)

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
