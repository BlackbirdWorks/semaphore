package api_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	serverError = "Server error"
)

const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0e0e0e0e-01"

func Test_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		wantName   string
		wantRoute  string
		wantRecord string
		wantStatus int
		wantError  bool
		// trustedCaller is observability.tracing.trustedCaller: the span joins the trace of the caller.
		trustedCaller bool
		// withFlags serves a flag set: without one the endpoints that need it answer 500.
		withFlags bool
	}{
		{
			name:          "huma operation of a trusted caller",
			method:        http.MethodGet,
			path:          v1FlagChange,
			wantName:      routeFlagChange,
			wantRoute:     v1FlagChange,
			wantRecord:    fixtures.LogMessageSuccess,
			wantStatus:    http.StatusOK,
			withFlags:     true,
			trustedCaller: true,
		},
		{
			name:       "huma operation",
			method:     http.MethodGet,
			path:       v1FlagChange,
			wantName:   routeFlagChange,
			wantRoute:  v1FlagChange,
			wantRecord: fixtures.LogMessageSuccess,
			wantStatus: http.StatusOK,
			withFlags:  true,
		},
		{
			name:       "huma operation failing",
			method:     http.MethodGet,
			path:       v1FlagChange,
			wantName:   routeFlagChange,
			wantRoute:  v1FlagChange,
			wantRecord: serverError,
			wantStatus: http.StatusInternalServerError,
			wantError:  true,
		},
		{
			name:       "raw handler",
			method:     http.MethodPost,
			path:       "/v1/feature/some-flag/eval",
			body:       `{"evaluationContext":{"key":"u"}}`,
			wantName:   "POST /v1/feature/{flagKey}/eval",
			wantRoute:  "/v1/feature/{flagKey}/eval",
			wantRecord: serverError,
			wantStatus: http.StatusInternalServerError,
			wantError:  true,
		},
		{
			name:       "no route",
			method:     http.MethodGet,
			path:       nope,
			wantName:   "GET /",
			wantRoute:  "/",
			wantRecord: "Client error",
			wantStatus: http.StatusNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			conf := testConfig(t)
			// a successful request is not logged at the default level: the debug level logs everything.
			conf.settings.Debug = true
			conf.settings.Telemetry.TrustedCaller = tt.trustedCaller

			if tt.withFlags {
				conf.flags = newDefaultFlags(t, nil)
			}

			var logged bytes.Buffer

			slogger, err := slogkit.New("json", "debug", slogkit.WithWriter(&logged))
			require.NoError(t, err)

			logger := slogger.Slog
			// without a flag set manager the endpoints that need one answer 500: the span of a failure is checked.
			srv := newTestServer(t, conf, &service.Services{}, logger,
				api.WithTracing(provider, propagation.TraceContext{}))

			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, strings.NewReader(tt.body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.Header.Set("Traceparent", traceparent)

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			assert.Equal(t, tt.wantStatus, rec.Code)

			// the handlers start their spans from the same provider: the span of the request is the server one
			spans := serverSpans(recorder)
			require.Len(t, spans, 1)
			span := spans[0]
			assert.Equal(t, tt.wantName, span.Name())
			assert.Equal(t, trace.SpanKindServer, span.SpanKind())
			assert.Equal(t, "github.com/blackbirdworks/huma-middleware/middleware/tracing",
				span.InstrumentationScope().Name, "the server span carries the scope of the middleware")

			callerTrace := "4bf92f3577b34da6a3ce929d0e0e4736"
			callerSpan := "00f067aa0e0e0e0e"

			if tt.trustedCaller {
				assert.Equal(t, callerTrace, span.SpanContext().TraceID().String(), "the trace of the caller")
				assert.Equal(t, callerSpan, span.Parent().SpanID().String(), "a child of the caller")
				assert.Empty(t, span.Links())
			} else {
				assert.NotEqual(t, callerTrace, span.SpanContext().TraceID().String(), "a new trace")
				assert.False(t, span.Parent().IsValid(), "the caller is untrusted: its span is not the parent")
				require.Len(t, span.Links(), 1)
				assert.Equal(t, callerSpan, span.Links()[0].SpanContext.SpanID().String(), "a link to the caller")
			}

			// the access record carries the trace and span IDs of the span, like the other lines of the request.
			// (the handler of the logger adds them from the context; each line has them exactly once)
			lines := strings.Split(strings.TrimSpace(logged.String()), "\n")
			records := make([]string, 0, len(lines))

			for _, line := range lines {
				var fields map[string]any

				require.NoError(t, jsonv2.Unmarshal([]byte(line), &fields, jsonkit.Lenient()), line)
				assert.Equal(t, span.SpanContext().TraceID().String(), fields["trace_id"], line)
				assert.Equal(t, span.SpanContext().SpanID().String(), fields["span_id"], line)
				assert.Equal(t, 1, strings.Count(line, `"trace_id"`), line)

				msg, _ := fields["msg"].(string)
				records = append(records, msg)
			}

			assert.Contains(t, records, tt.wantRecord)

			attrs := map[attribute.Key]attribute.Value{}
			for _, kv := range span.Attributes() {
				attrs[kv.Key] = kv.Value
			}

			assert.Equal(t, int64(tt.wantStatus), attrs["http.response.status_code"].AsInt64())
			assert.Equal(t, tt.method, attrs["http.request.method"].AsString())
			assert.Equal(t, tt.wantRoute, attrs["http.route"].AsString())
			assert.Equal(
				t,
				tracing.WorkRequest,
				attrs[tracing.AttrWork].AsString(),
				"a server span is the work of a request",
			)
			assert.NotContains(t, attrs, attribute.Key(tracing.AttrComponent), "only background work has a component")

			if tt.wantError {
				assert.Equal(t, codes.Error, span.Status().Code)
			} else {
				assert.Equal(t, codes.Unset, span.Status().Code)
			}
		})
	}
}

// The API key of a stream request is in its query string (a browser EventSource cannot send headers): neither the
// span nor the access record of the request holds it.
func Test_TracingAndLogsDoNotRecordTheAPIKey(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("c2VjcmV0LWtleS12YWx1ZQ==")

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

	t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

	conf := testConfig(t)
	conf.settings.Debug = true
	conf.flags = newDefaultFlags(t, nil)
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	srv := newTestServer(t, conf, &service.Services{}, logger,
		api.WithTracing(provider, propagation.TraceContext{}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, v1FlagChange+"?apiKey="+secret, http.NoBody)
	req.RequestURI = v1FlagChange + "?apiKey=" + secret

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)

	spans := recorder.Ended()
	require.Len(t, spans, 1)

	attrs := map[attribute.Key]attribute.Value{}

	for _, kv := range spans[0].Attributes() {
		attrs[kv.Key] = kv.Value

		assert.NotContains(t, kv.Value.String(), secret, "span attribute %s", kv.Key)
	}

	// the span records the path of the request and no query: nothing of the URL has to be hidden from it
	assert.Equal(t, v1FlagChange, attrs["url.path"].AsString())
	assert.NotContains(t, attrs, attribute.Key("url.query"))
	assert.NotContains(t, attrs, attribute.Key("url.full"))

	require.NotEmpty(t, logs.All())

	var requests []any

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, secret)

		for key, value := range entry.ContextMap() {
			assert.NotContains(t, fmt.Sprint(value), secret, "log field %s", key)
		}

		if request, ok := entry.ContextMap()["request"]; ok {
			requests = append(requests, request)
		}
	}

	assert.Contains(t, requests, "GET "+v1FlagChange+"?apiKey=REDACTED")
}

// Test_TracingOps checks what the ops listener traces: the admin API, with the span of the main chain (the incoming
// traceparent is a link, the route is the name), and nothing else.
func Test_TracingOps(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		method    string
		path      string
		wantName  string
		wantSpans int
	}{
		{
			name: "admin refresh", method: http.MethodPost, path: adminV1Retriever,
			wantName: "POST /admin/v1/retriever/refresh", wantSpans: 1,
		},
		{
			name: "admin validate", method: http.MethodPost, path: adminV1Flags,
			wantName: "POST /admin/v1/flags/validate", wantSpans: 1,
		},
		{name: "readyz", method: http.MethodGet, path: readyzPath},
		{name: "livez", method: http.MethodGet, path: livezPath},
		{name: "metrics", method: http.MethodGet, path: metricsPath},
		{name: "health", method: http.MethodGet, path: healthPath},
		{name: "info", method: http.MethodGet, path: info},
		{name: "pprof", method: http.MethodGet, path: heapPath},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			srv := listenerServerTraced(t, provider)

			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, http.NoBody)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.Header.Set("Traceparent", traceparent)
			req.Header.Set("X-Api-Key", "admin-key")

			srv.OpsHandler().ServeHTTP(httptest.NewRecorder(), req)

			spans := serverSpans(recorder)
			require.Len(t, spans, tt.wantSpans)

			if tt.wantSpans == 0 {
				return
			}

			span := spans[0]
			assert.Equal(t, tt.wantName, span.Name())
			assert.Equal(t, trace.SpanKindServer, span.SpanKind())
			assert.False(t, span.Parent().IsValid())
			require.Len(t, span.Links(), 1)
			assert.Equal(t, "00f067aa0e0e0e0e", span.Links()[0].SpanContext.SpanID().String())

			attrs := map[attribute.Key]attribute.Value{}
			for _, kv := range span.Attributes() {
				attrs[kv.Key] = kv.Value
			}

			assert.Positive(t, attrs["http.response.status_code"].AsInt64())
		})
	}
}

// Test_TracingMainHealth checks that the main listener traces a client request and none of the health and probe
// endpoints, an unclean path included.
func Test_TracingMainHealth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		method    string
		path      string
		wantSpans int
	}{
		{name: "client request", method: http.MethodPost, path: v1Allflags, wantSpans: 1},
		{name: "ready probe", method: http.MethodGet, path: readyzPath},
		{name: "live probe", method: http.MethodGet, path: livezPath},
		{name: "startupz", method: http.MethodGet, path: startupzPath},
		{name: "health check", method: http.MethodGet, path: healthPath},
		{name: "unclean readyz", method: http.MethodGet, path: "//readyz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			srv := listenerServerTraced(t, provider)

			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, http.NoBody)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			srv.Handler().ServeHTTP(httptest.NewRecorder(), req)

			assert.Len(t, recorder.Ended(), tt.wantSpans)
		})
	}
}

// Test_OTelMetrics checks that the HTTP server metrics of a request go to the meter provider of the service,
// with the route.
func Test_OTelMetrics(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		path      string
		wantRoute string
	}{
		{name: "huma operation", path: v1FlagChange, wantRoute: v1FlagChange},
		{name: "raw handler", path: "/v1/feature/some-flag/eval", wantRoute: "/v1/feature/{flagKey}/eval"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reader := sdkmetric.NewManualReader()
			meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			traces := sdktrace.NewTracerProvider()
			srv := newTestServer(t,
				testConfig(t),
				&service.Services{},
				newTestLogger(t).Slog,
				api.WithTracing(traces, propagation.TraceContext{}),
				api.WithMeterProvider(meters),
			)

			method := http.MethodGet
			if tt.path != v1FlagChange {
				method = http.MethodPost
			}

			srv.Handler().ServeHTTP(httptest.NewRecorder(),
				httptest.NewRequestWithContext(t.Context(), method, tt.path, nil))

			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &data))

			routes := durationRoutes(t, &data)

			assert.Equal(t, []string{tt.wantRoute}, routes)
		})
	}
}

// durationRoutes returns the http.route of every data point of the server request duration.
func durationRoutes(t *testing.T, data *metricdata.ResourceMetrics) []string {
	t.Helper()

	var routes []string

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "http.server.request.duration" {
				continue
			}

			histogram, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)

			for _, point := range histogram.DataPoints {
				if route, found := point.Attributes.Value("http.route"); found {
					routes = append(routes, route.AsString())
				}
			}
		}
	}

	return routes
}

// WithGlobalTelemetry makes the server install its tracer provider (a no-op one when OpenTelemetry is off) as the
// process-wide one when it starts; without the option the global provider is left alone. The tracer provider of the
// process is global state: the rows run one after the other and put back what they found.
//
//nolint:paralleltest // the global tracer provider of the process is the thing under test
func TestWithGlobalTelemetry(t *testing.T) {
	tests := []struct {
		name          string
		opts          []api.Option
		wantInstalled bool
	}{
		{name: "no option", wantInstalled: false},
		{name: "with the option", opts: []api.Option{api.WithGlobalTelemetry()}, wantInstalled: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := otel.GetTracerProvider()
			sentinel := sdktrace.NewTracerProvider()

			otel.SetTracerProvider(sentinel)
			t.Cleanup(func() {
				otel.SetTracerProvider(before)
				require.NoError(t, sentinel.Shutdown(context.Background()))
			})

			listener, port := testhelpers.ListenLocal(t)
			conf := &testConf{settings: api.Settings{
				Mode:                     api.ServerModeHTTP,
				Port:                     port,
				Version:                  "",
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
				WebsocketPingInterval:    0,
				MonitoringPort:           0,
				EnableH2C:                false,
				Debug:                    false,
				Swagger:                  false,
				Pprof:                    false,
				ExposeLegacyMetrics:      false,
				DisableVersionHeader:     false,
				DisableSemaphoreMetadata: false,
			}}
			conf.flags = newDefaultFlags(t, nil)

			t.Cleanup(conf.flags.Close)

			srv := newTestServer(t, conf, &service.Services{}, slog.New(slog.DiscardHandler),
				append([]api.Option{api.WithListener(listener)}, tt.opts...)...)

			go srv.StartWithContext(context.Background())

			t.Cleanup(func() { srv.Stop(context.Background()) })

			waitForServer(t, fmt.Sprintf(httpLocalhostD, port))

			_, isNoop := otel.GetTracerProvider().(noop.TracerProvider)
			assert.Equal(t, tt.wantInstalled, isNoop)
			assert.Equal(t, !tt.wantInstalled, otel.GetTracerProvider() == trace.TracerProvider(sentinel))
		})
	}
}

// The error handler that the server installs logs through the logger of the server, which the server puts in the
// context that it gives to the installation. The handler is process-wide state: the test restores it.
func TestWithGlobalTelemetry_ErrorHandlerLogsThroughTheServerLogger(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://example.com:4318")

	before, beforePropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()

	t.Cleanup(func() {
		otel.SetTracerProvider(before)
		otel.SetTextMapPropagator(beforePropagator)
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {}))
	})

	listener, port := testhelpers.ListenLocal(t)
	conf := &testConf{settings: api.Settings{
		Mode:                     api.ServerModeHTTP,
		Port:                     port,
		Version:                  "",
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
		WebsocketPingInterval:    0,
		MonitoringPort:           0,
		EnableH2C:                false,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}}
	conf.flags = newDefaultFlags(t, nil)

	t.Cleanup(conf.flags.Close)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	srv := newTestServer(t, conf, &service.Services{}, logger,
		api.WithListener(listener), api.WithGlobalTelemetry())

	go srv.StartWithContext(context.Background())

	t.Cleanup(func() { srv.Stop(context.Background()) })

	waitForServer(t, fmt.Sprintf(httpLocalhostD, port))

	otel.Handle(errBind)

	lines := 0

	for _, rec := range logs.All() {
		if rec.Message == "OTel error" {
			lines++
		}
	}

	assert.Equal(t, 1, lines)
}

// serverSpans are the ended spans of the requests: the handlers add spans of their own, as children, to the same
// recorder.
func serverSpans(recorder *tracetest.SpanRecorder) []sdktrace.ReadOnlySpan {
	var spans []sdktrace.ReadOnlySpan

	for _, span := range recorder.Ended() {
		if span.SpanKind() == trace.SpanKindServer {
			spans = append(spans, span)
		}
	}

	return spans
}

// Test_TracingHandlerSpans checks that the spans the handlers start themselves (below the server span) go to the tracer
// provider the server was given, one case for each handler: a handler never reads the global provider, so the test
// sets none and the spans are in the recorder of the provider that was injected.
func Test_TracingHandlerSpans(t *testing.T) {
	t.Parallel()

	const evalBody = `{"evaluationContext":{"key":"u"}}`

	const (
		ofrepBody    = `{"context":{"targetingKey":"u"}}`
		validateBody = `{"test-flag":{"variations":{"a":1},"defaultRule":{"variation":"a"}}}`
	)

	tests := []struct {
		name     string
		path     string
		body     string
		wantSpan string
		ops      bool
	}{
		{name: "all flags", path: v1Allflags, body: evalBody, wantSpan: "AllFlagsState"},
		{name: "flag evaluation", path: v1FeatureTest, body: evalBody, wantSpan: "flagEvaluation"},
		{name: "collector", path: v1DataCollector, body: `{"events":[]}`, wantSpan: "collectEventData"},
		{
			name: "configuration", path: v1FlagConfiguration, body: `{"flags":["test-flag"]}`,
			wantSpan: "flagConfiguration",
		},
		{name: "OFREP evaluation", path: ofrepEvaluateTestFlag, body: ofrepBody, wantSpan: "flagEvaluation"},
		{name: "OFREP bulk", path: "/ofrep/v1/evaluate/flags", body: ofrepBody, wantSpan: "AllFlagsState"},
		{name: "validate flags", path: adminV1Flags, body: validateBody, wantSpan: "validateFlags", ops: true},
		{name: "manifest", path: openfeatureV0Manifest, wantSpan: "getManifest", ops: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			srv := listenerServerTraced(t, provider)
			handler, key := srv.Handler(), evalKey

			if tt.ops {
				handler, key = srv.OpsHandler(), adminKey
			}

			method := http.MethodPost
			if tt.path == openfeatureV0Manifest {
				method = http.MethodGet
			}

			req := httptest.NewRequestWithContext(t.Context(), method, tt.path, strings.NewReader(tt.body))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.Header.Set("X-Api-Key", key)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			require.Less(t, rec.Code, http.StatusInternalServerError, rec.Body.String())

			ended := recorder.Ended()
			names := make([]string, 0, len(ended))

			for _, span := range ended {
				names = append(names, span.Name())
			}

			assert.Contains(t, names, tt.wantSpan, "the span of the handler is in the injected provider")
		})
	}
}

// A key in the apiKey query parameter of a stream is what a browser EventSource sends: neither the logs nor the spans
// nor the response of the stream endpoints may carry it, whether the key is accepted or refused.
func Test_TracingAndLogsDoNotRecordTheStreamKey(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("c2VjcmV0LWtleS12YWx1ZQ==")

	tests := []struct {
		name   string
		path   string
		accept bool
	}{
		{name: "websocket, refused key", path: streamV1Ws},
		{name: "websocket, accepted key", path: streamV1Ws, accept: true},
		{name: "sse, refused key", path: streamV1Sse},
		{name: "sse, accepted key", path: streamV1Sse, accept: true},
		{name: "legacy websocket, refused key", path: fixtures.WebsocketFlagChangePath},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			conf := testConfig(t)
			conf.settings.Debug = true
			conf.flags = newDefaultFlags(t, nil)
			conf.keys = relaymock.Keys{Admin: []string{fixtureAdminKey}}

			if tt.accept {
				conf.keys.Evaluation = []string{secret}
			}

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			srv := newTestServer(t, conf, &service.Services{}, logger,
				api.WithTracing(provider, propagation.TraceContext{}))

			ctx, cancel := context.WithCancel(t.Context())
			cancel() // an accepted stream ends at once

			req := httptest.NewRequestWithContext(ctx, http.MethodGet, tt.path+"?apiKey="+secret, http.NoBody)
			req.RequestURI = tt.path + "?apiKey=" + secret

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			assert.NotContains(t, rec.Body.String(), secret)
			assert.NotContains(t, fmt.Sprint(rec.Header()), secret)
			requireNoSecretInSpans(t, recorder.Ended(), secret)
			requireNoSecretInLogs(t, logs.All(), secret)
		})
	}
}

func requireNoSecretInSpans(t *testing.T, spans []sdktrace.ReadOnlySpan, secret string) {
	t.Helper()

	for _, span := range spans {
		assert.NotContains(t, span.Name(), secret)
		assert.NotContains(t, span.Status().Description, secret)

		for _, kv := range span.Attributes() {
			assert.NotContains(t, kv.Value.String(), secret, "span attribute %s", kv.Key)
		}

		for _, event := range span.Events() {
			assert.NotContains(t, fmt.Sprint(event), secret, "span event")
		}
	}
}

func requireNoSecretInLogs(t *testing.T, entries []slogutil.Entry, secret string) {
	t.Helper()
	require.NotEmpty(t, entries)

	for _, entry := range entries {
		assert.NotContains(t, entry.Message, secret)

		for key, value := range entry.ContextMap() {
			assert.NotContains(t, fmt.Sprint(value), secret, "log field %s", key)
		}
	}
}

// Test_TracingSampling checks what the sampler and the incoming traceparent decide: a request without one starts a
// trace that the ratio sampler decides on, a sampled parent is joined and recorded, an unsampled parent is joined and
// not recorded, and the trace ID of the parent reaches the context of the handlers (the log lines read it from there,
// the same context the propagator injects from into an outgoing call) only when the caller is trusted.
func Test_TracingSampling(t *testing.T) {
	t.Parallel()

	const (
		callerTrace      = "4bf92f3577b34da6a3ce929d0e0e4736"
		sampledParent    = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0e0e0e0e-01"
		notSampledParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0e0e0e0e-00"
	)

	tests := []struct {
		name        string
		traceparent string
		ratio       float64
		wantSpans   int
		trusted     bool
		// wantJoined: the trace of the request is the trace of the caller.
		wantJoined bool
	}{
		{name: "no traceparent, ratio 1", ratio: 1, wantSpans: 1},
		{name: "no traceparent, ratio 0", ratio: 0, wantSpans: 0},
		{name: "sampled parent, trusted", traceparent: sampledParent, trusted: true, wantSpans: 1, wantJoined: true},
		{name: "unsampled parent, trusted", traceparent: notSampledParent, trusted: true, wantJoined: true},
		{name: "sampled parent, untrusted", traceparent: sampledParent, ratio: 1, wantSpans: 1},
		{name: "unsampled parent, untrusted, ratio 0", traceparent: notSampledParent, ratio: 0, wantSpans: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(
				sdktrace.WithSpanProcessor(recorder),
				sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(tt.ratio))),
			)

			t.Cleanup(func() { _ = provider.Shutdown(context.WithoutCancel(t.Context())) })

			conf := testConfig(t)
			conf.settings.Debug = true
			conf.settings.Telemetry.TrustedCaller = tt.trusted

			var logged bytes.Buffer

			slogger, err := slogkit.New("json", "debug", slogkit.WithWriter(&logged))
			require.NoError(t, err)

			srv := newTestServer(t, conf, &service.Services{}, slogger.Slog,
				api.WithTracing(provider, propagation.TraceContext{}))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, nope, nil)
			if tt.traceparent != "" {
				req.Header.Set("Traceparent", tt.traceparent)
			}

			srv.Handler().ServeHTTP(httptest.NewRecorder(), req)

			spans := serverSpans(recorder)
			require.Len(t, spans, tt.wantSpans)

			var fields map[string]any

			line, _, _ := strings.Cut(strings.TrimSpace(logged.String()), "\n")
			require.NoError(t, jsonv2.Unmarshal([]byte(line), &fields, jsonkit.Lenient()), line)

			traceID, _ := fields["trace_id"].(string)
			assert.Len(t, traceID, 32, "the context of the request carries a valid trace ID: %s", line)
			assert.Equal(t, tt.wantJoined, traceID == callerTrace)

			for _, span := range spans {
				assert.Equal(t, traceID, span.SpanContext().TraceID().String())
			}
		})
	}
}
