package opentelemetry_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	samplerAlwaysOn          = "always_on"
	samplerAlwaysOff         = "always_off"
	jaegerRemote             = "jaeger_remote"
	httpsExampleCom4318      = "https://example.com:4318"
	httpsOtlpExampleCom      = "https://otlp.example.com:4318"
	otelExporterOtlpEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"
	otelTracesSampler        = "OTEL_TRACES_SAMPLER"
	spanName                 = "op"
	defaultServiceName       = "semaphore"
)

var errTestError = errors.New("test error")

var (
	errExporterShutdown = errors.New("exporter shutdown failed")
	errMeterShutdown    = errors.New("meter provider shutdown failed")
)

// recordingExporter is a span exporter that keeps the spans it gets and counts its shutdowns.
type recordingExporter struct {
	err       error
	spans     []sdktrace.ReadOnlySpan
	shutdowns int
	mu        sync.Mutex
}

// probeMetricReader is a manual metric reader whose shutdown is observed and collects pending metrics on shutdown.
type probeMetricReader struct {
	*sdkmetric.ManualReader

	err  error
	rm   metricdata.ResourceMetrics
	done bool
	mu   sync.Mutex
}

func (e *recordingExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.spans = append(e.spans, spans...)

	return nil
}

func (e *recordingExporter) Shutdown(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.shutdowns++

	return e.err
}

func (e *recordingExporter) names() []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	out := make([]string, 0, len(e.spans))
	for _, span := range e.spans {
		out = append(out, span.Name())
	}

	return out
}

func (e *recordingExporter) hasShutDown() bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.shutdowns > 0
}

func (e *recordingExporter) resource() map[string]attribute.Value {
	e.mu.Lock()
	defer e.mu.Unlock()

	out := map[string]attribute.Value{}

	if len(e.spans) == 0 {
		return out
	}

	for _, attr := range e.spans[0].Resource().Attributes() {
		out[string(attr.Key)] = attr.Value
	}

	return out
}

// restoreGlobals puts the process-wide OpenTelemetry registry back when the test ends: Install changes it.
func restoreGlobals(t *testing.T) {
	t.Helper()

	provider, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()

	t.Cleanup(func() {
		otel.SetTracerProvider(provider)
		otel.SetTextMapPropagator(propagator)
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {}))
	})
}

// traced installs the service, starts one span on the global provider, ends it and flushes the provider. It returns
// whether the span was sampled.
func traced(t *testing.T, svc *opentelemetry.OtelService) bool {
	t.Helper()

	svc.Install(logctx.With(t.Context(), slog.New(slog.DiscardHandler)))

	_, span := otel.Tracer(fixtures.PlaceholderTest).Start(t.Context(), spanName)
	sampled := span.SpanContext().IsSampled()

	span.End()

	if provider, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); ok {
		require.NoError(t, provider.ForceFlush(t.Context()))
	}

	return sampled
}

// The service creates the tracer provider of its configuration without installing it, and installs it when asked: the
// spans of the global provider then reach the exporter. t.Setenv: the OpenTelemetry SDK reads OTEL_* from the process
// environment, and the registry of the SDK is process-wide.
func TestOtelService_Init(t *testing.T) {
	tests := []struct {
		name      string
		wantSpans []string
		settings  opentelemetry.Settings
		wantNoop  bool
	}{
		{name: "no config", settings: opentelemetry.Settings{}, wantNoop: true, wantSpans: []string{}},
		{
			name:      "disabled",
			settings:  opentelemetry.Settings{SDKDisabled: true, ExporterOTLPEndpoint: httpsExampleCom4318},
			wantNoop:  true,
			wantSpans: []string{},
		},
		{
			name:      "an endpoint creates the tracer provider",
			settings:  opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318},
			wantSpans: []string{spanName},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			endpoint := httpsExampleCom4318
			if tt.wantNoop {
				endpoint = "" // an endpoint in the environment turns OpenTelemetry on
			}

			t.Setenv(otelExporterOtlpEndpoint, endpoint)
			restoreGlobals(t)

			exporter := &recordingExporter{}
			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(exporter))
			before := otel.GetTracerProvider()

			require.NoError(t, svc.Init(t.Context(), &tt.settings))
			assert.Equal(t, before, otel.GetTracerProvider(), "Init must not change the global provider")

			traced(t, &svc)

			if tt.wantNoop {
				assert.Equal(t, noop.NewTracerProvider(), otel.GetTracerProvider())
			} else {
				assert.IsType(t, &sdktrace.TracerProvider{}, otel.GetTracerProvider())
			}

			assert.Equal(t, tt.wantSpans, exporter.names())
			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

// The sampler of the configuration decides which spans are exported: no setting samples everything, another value is
// the one the SDK reads from OTEL_TRACES_SAMPLER.
func TestOtelService_Init_Sampler(t *testing.T) {
	tests := []struct {
		name        string
		sampler     string
		env         string
		wantSpans   []string
		wantSampled bool
	}{
		{name: "unset samples everything", wantSampled: true, wantSpans: []string{spanName}},
		{
			name: "the sampler of the environment", sampler: samplerAlwaysOff, env: samplerAlwaysOff,
			wantSpans: []string{},
		},
		{
			name: "a sampler that samples", sampler: samplerAlwaysOn, env: samplerAlwaysOn, wantSampled: true,
			wantSpans: []string{spanName},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(otelExporterOtlpEndpoint, httpsExampleCom4318)
			t.Setenv(otelTracesSampler, tt.env)
			restoreGlobals(t)

			exporter := &recordingExporter{}
			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(exporter))

			require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{
				OTLPEndpoint: httpsExampleCom4318, Sampler: tt.sampler,
			}))

			assert.Equal(t, tt.wantSampled, traced(t, &svc))
			assert.Equal(t, tt.wantSpans, exporter.names())
			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

// The jaeger_remote sampler asks the sampling server of the configuration, for the service of the configuration, at
// the refresh interval, and follows the strategy it gets.
func TestOtelService_Init_JaegerRemoteSampler(t *testing.T) {
	tests := []struct {
		name        string
		serviceName string
		wantService string
	}{
		{name: "the default service name", wantService: defaultServiceName},
		{name: "a service name", serviceName: "payments", wantService: "payments"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(otelExporterOtlpEndpoint, httpsExampleCom4318)
			t.Setenv(otelTracesSampler, "")
			restoreGlobals(t)

			var requests atomic.Int64

			services := make(chan string, 64)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)

				select {
				case services <- r.URL.Query().Get("service"):
				default:
				}

				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(`{"strategyType":"PROBABILISTIC","probabilisticSampling":{"samplingRate":0}}`))
			}))
			t.Cleanup(srv.Close)

			exporter := &recordingExporter{}
			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(exporter))

			require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{
				OTLPEndpoint:                 httpsExampleCom4318,
				ServiceName:                  tt.serviceName,
				Sampler:                      jaegerRemote,
				JaegerSamplerManagerHostPort: srv.URL,
				JaegerSamplerRefreshInterval: "10ms",
				JaegerSamplerMaxOperations:   42,
			}))

			svc.Install(logctx.With(t.Context(), slog.New(slog.DiscardHandler)))

			// the strategy of the server (a rate of 0) takes the place of the initial sampler, which samples everything
			require.Eventually(t, func() bool {
				_, span := otel.Tracer(fixtures.PlaceholderTest).Start(t.Context(), spanName)
				defer span.End()

				return !span.SpanContext().IsSampled()
			}, 20*time.Second, time.Millisecond, "the strategy of the server to apply")

			require.Eventually(t, func() bool { return requests.Load() >= 3 }, 20*time.Second, time.Millisecond,
				"the sampler to refresh its strategy")
			assert.Equal(t, tt.wantService, <-services)
			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

// The resource of the spans and of the metrics describes the service: its name, its version, the runtime and the
// attributes of the configuration.
func TestOtelService_Init_Resource(t *testing.T) {
	tests := []struct {
		want     map[string]string
		name     string
		settings opentelemetry.Settings
	}{
		{
			name:     "defaults",
			settings: opentelemetry.Settings{Version: fixtures.VersionOneTwoThree},
			want: map[string]string{
				"service.name": defaultServiceName, "service.version": fixtures.VersionOneTwoThree,
				"process.runtime.name": "go",
			},
		},
		{
			name: "the service name and the attributes of the configuration",
			settings: opentelemetry.Settings{
				ServiceName: fixtures.PlaceholderTest, Version: fixtures.VersionOneTwoThree,
				ResourceAttributes: map[string]string{"key1": "val1", "key2": "val2"},
			},
			want: map[string]string{
				"service.name": fixtures.PlaceholderTest, "service.version": fixtures.VersionOneTwoThree,
				"process.runtime.name": "go", "key1": "val1", "key2": "val2",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(otelExporterOtlpEndpoint, httpsExampleCom4318)
			t.Setenv(otelTracesSampler, "")
			restoreGlobals(t)

			settings := tt.settings
			settings.OTLPEndpoint = httpsExampleCom4318

			exporter := &recordingExporter{}
			reader := sdkmetric.NewManualReader()
			svc := opentelemetry.NewOtelService(
				opentelemetry.WithSpanExporter(exporter), opentelemetry.WithMetricReader(reader),
			)

			require.NoError(t, svc.Init(t.Context(), &settings))
			require.NoError(t, svc.InitMetrics(t.Context(), &settings))
			require.True(t, traced(t, &svc))

			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &data))

			fromSpans, fromMetrics := map[string]string{}, map[string]string{}

			for key, value := range exporter.resource() {
				fromSpans[key] = value.String()
			}

			for _, attr := range data.Resource.Attributes() {
				fromMetrics[string(attr.Key)] = attr.Value.String()
			}

			for key, want := range tt.want {
				assert.Equal(t, want, fromSpans[key], "span resource %s", key)
				assert.Equal(t, want, fromMetrics[key], "metric resource %s", key)
			}

			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

// Install makes the provider of the service the global one, with the error handler and the propagator of the relay
// proxy, and a service that found OpenTelemetry disabled installs a no-op provider.
func TestOtelService_Install(t *testing.T) {
	tests := []struct {
		name       string
		wantFields []string
		wantLogs   []string
		settings   opentelemetry.Settings
		wantNoop   bool
	}{
		{
			name:       "enabled",
			settings:   opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318},
			wantFields: []string{fieldTraceparent, fieldTracestate, baggageField},
			wantLogs:   []string{"OTel error"},
		},
		{name: "disabled", wantNoop: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			endpoint := httpsExampleCom4318
			if tt.wantNoop {
				endpoint = "" // an endpoint in the environment turns OpenTelemetry on
			}

			t.Setenv(otelExporterOtlpEndpoint, endpoint)
			restoreGlobals(t)

			// the fields of the propagator are those of the one that was installed before, when nothing is installed
			before := otel.GetTextMapPropagator().Fields()
			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))

			require.NoError(t, svc.Init(t.Context(), &tt.settings))

			obs, logs := slogutil.NewObserver(slog.LevelInfo)
			svc.Install(logctx.With(t.Context(), obs))
			otel.Handle(errTestError)

			if tt.wantNoop {
				assert.Equal(t, noop.NewTracerProvider(), otel.GetTracerProvider())
				assert.ElementsMatch(t, before, otel.GetTextMapPropagator().Fields())
				assert.Empty(t, logs.All())

				return
			}

			assert.IsType(t, &sdktrace.TracerProvider{}, otel.GetTracerProvider())
			assert.ElementsMatch(t, tt.wantFields, otel.GetTextMapPropagator().Fields())

			got := logs.All()
			require.Len(t, got, len(tt.wantLogs))
			assert.Equal(t, slog.LevelError, got[0].Level)
			assert.Equal(t, tt.wantLogs[0], got[0].Message)
			assert.Equal(t,
				map[string]any{"error": errTestError.Error(), "class": "other", "similarErrorsLeftOut": int64(0)},
				got[0].ContextMap())
			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

// ExportEnvironment and t.Setenv change the process environment, which the OpenTelemetry SDK reads.
func TestExportEnvironment(t *testing.T) {
	tests := []struct {
		name         string
		endpoint     string
		otlpEndpoint string
		wantEnv      string
	}{
		{
			name:     "the openTelemetryOtlpEndpoint element is exported",
			endpoint: httpsExampleCom4318,
			wantEnv:  httpsExampleCom4318,
		},
		{
			name:         "the OTLP exporter endpoint is exported when the environment has none",
			otlpEndpoint: httpsOtlpExampleCom,
			wantEnv:      httpsOtlpExampleCom,
		},
		{name: "no endpoint exports nothing", endpoint: "", wantEnv: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(otelExporterOtlpEndpoint, "")

			opentelemetry.ExportEnvironment(
				os.Getenv,
				&opentelemetry.Settings{OTLPEndpoint: tt.endpoint, ExporterOTLPEndpoint: tt.otlpEndpoint},
			)
			assert.Equal(t, tt.wantEnv, os.Getenv(otelExporterOtlpEndpoint))
		})
	}
}

// The sampler of the bootstrap file reaches the SDK, which reads OTEL_TRACES_SAMPLER; the bootstrap file wins over the
// variable, and the jaeger_remote sampler is built by the service itself.
func TestExportEnvironment_Sampler(t *testing.T) {
	tests := []struct {
		name    string
		sampler string
		current string
		wantEnv string
	}{
		{name: "the sampler of the file is exported", sampler: samplerAlwaysOff, wantEnv: samplerAlwaysOff},
		{name: "a ratio sampler is exported", sampler: "parentbased_traceidratio", wantEnv: "parentbased_traceidratio"},
		{
			name:    "the bootstrap file wins over the variable",
			sampler: samplerAlwaysOff,
			current: samplerAlwaysOn,
			wantEnv: samplerAlwaysOff,
		},
		{name: "no sampler in the file leaves the variable", current: samplerAlwaysOn, wantEnv: samplerAlwaysOn},
		{name: "jaeger_remote is not exported", sampler: jaegerRemote, wantEnv: ""},
		{name: "no sampler exports nothing", wantEnv: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(otelTracesSampler, tt.current)
			t.Setenv(otelExporterOtlpEndpoint, "")

			opentelemetry.ExportEnvironment(
				os.Getenv,
				&opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318, Sampler: tt.sampler},
			)
			assert.Equal(t, tt.wantEnv, os.Getenv(otelTracesSampler))
		})
	}
}

// The endpoint of the bootstrap file wins over the variables, those of one signal included; with none in the file the
// variables are left as they are.
func TestExportEnvironment_Endpoint(t *testing.T) {
	tests := []struct {
		name           string
		general        string
		traces         string
		tracesExporter string
		wantGeneral    string
		wantTraces     string
		settings       opentelemetry.Settings
	}{
		{
			name:     "the bootstrap file wins over the general variable",
			settings: opentelemetry.Settings{OTLPEndpoint: bogusEndpoint},
			general:  httpsExampleCom4318, wantGeneral: bogusEndpoint,
		},
		{
			name:     "the bootstrap file wins over the variable of one signal",
			settings: opentelemetry.Settings{OTLPEndpoint: bogusEndpoint},
			traces:   httpsExampleCom4318, wantGeneral: bogusEndpoint, wantTraces: "",
		},
		{
			name:     "a metrics-only configuration gets the endpoint of the file",
			settings: opentelemetry.Settings{OTLPEndpoint: bogusEndpoint}, tracesExporter: "none",
			general: httpsExampleCom4318, wantGeneral: bogusEndpoint,
		},
		{
			name:     "the variables stay without an endpoint in the file",
			settings: opentelemetry.Settings{Sampler: samplerAlwaysOn},
			general:  httpsExampleCom4318, traces: httpsOtlpExampleCom,
			wantGeneral: httpsExampleCom4318, wantTraces: httpsOtlpExampleCom,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(otelExporterOtlpEndpoint, tt.general)
			t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", tt.traces)
			t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
			t.Setenv("OTEL_TRACES_EXPORTER", tt.tracesExporter)

			opentelemetry.ExportEnvironment(os.Getenv, &tt.settings)

			assert.Equal(t, tt.wantGeneral, os.Getenv(otelExporterOtlpEndpoint))
			assert.Equal(t, tt.wantTraces, os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"))
		})
	}
}

func (r *probeMetricReader) Shutdown(ctx context.Context) error {
	r.mu.Lock()
	collectErr := r.Collect(ctx, &r.rm)
	r.done = true
	r.mu.Unlock()

	return errors.Join(collectErr, r.ManualReader.Shutdown(ctx), r.err)
}

func (r *probeMetricReader) wasShutDown() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.done
}

func (r *probeMetricReader) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var out []string

	for _, scope := range r.rm.ScopeMetrics {
		for _, item := range scope.Metrics {
			out = append(out, item.Name)
		}
	}

	return out
}

// A failure of any part of the service does not keep the others from being shut down, the errors that are returned are
// exactly the failing ones, and the metrics that were pending are delivered to the reader during the shutdown (the
// final flush). A span that ends after the shutdown is not exported.
func TestOtelService_Stop(t *testing.T) {
	tests := []struct {
		exporterErr   error
		meterErr      error
		name          string
		wantErrs      []error
		wantNotErrors []error
	}{
		{
			name: "exporter fails", exporterErr: errExporterShutdown, wantErrs: []error{errExporterShutdown},
			wantNotErrors: []error{errMeterShutdown},
		},
		{
			name: "meter fails", meterErr: errMeterShutdown, wantErrs: []error{errMeterShutdown},
			wantNotErrors: []error{errExporterShutdown},
		},
		{
			name: "all fail", exporterErr: errExporterShutdown, meterErr: errMeterShutdown,
			wantErrs: []error{errExporterShutdown, errMeterShutdown},
		},
		{name: "none fails", wantNotErrors: []error{errExporterShutdown, errMeterShutdown}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(otelExporterOtlpEndpoint, httpsExampleCom4318)
			t.Setenv(otelTracesSampler, "")
			restoreGlobals(t)

			exporter := &recordingExporter{err: tt.exporterErr}
			reader := &probeMetricReader{ManualReader: sdkmetric.NewManualReader(), err: tt.meterErr}
			svc := opentelemetry.NewOtelService(
				opentelemetry.WithSpanExporter(exporter), opentelemetry.WithMetricReader(reader),
			)
			settings := &opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318}

			require.NoError(t, svc.Init(t.Context(), settings))
			require.NoError(t, svc.InitMetrics(t.Context(), settings))
			require.True(t, traced(t, &svc))

			counter, err := svc.MeterProvider().Meter(fixtures.PlaceholderTest).Int64Counter("test.pending")
			require.NoError(t, err)
			counter.Add(t.Context(), 1)
			require.Empty(t, reader.names(), "nothing was collected before the shutdown")

			stopErr := svc.Stop(t.Context())

			assert.True(t, exporter.hasShutDown(), "the span exporter was shut down")
			assert.True(t, reader.wasShutDown(), "the meter provider (its reader) was shut down")
			assert.Contains(t, reader.names(), "test.pending", "the pending metrics were flushed by the shutdown")

			_, late := otel.Tracer(fixtures.PlaceholderTest).Start(t.Context(), "late")
			late.End()

			assert.Equal(t, []string{spanName}, exporter.names(), "the tracer provider was shut down")

			for _, want := range tt.wantErrs {
				require.ErrorIs(t, stopErr, want)
			}

			for _, notWant := range tt.wantNotErrors {
				require.NotErrorIs(t, stopErr, notWant)
			}

			if len(tt.wantErrs) == 0 {
				require.NoError(t, stopErr)
			}
		})
	}
}

func TestEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		env      map[string]string
		name     string
		settings opentelemetry.Settings
		want     bool
	}{
		{name: "no endpoint", settings: opentelemetry.Settings{}, want: false},
		{name: "the endpoint variable", env: map[string]string{envEndpoint: httpsExampleCom4318}, want: true},
		{name: "the traces exporter variable", env: map[string]string{envTraces: "console"}, want: true},
		{
			name: "the traces exporter none",
			env:  map[string]string{envEndpoint: httpsExampleCom4318, envTraces: noneValue},
		},
		{
			name: "disabled by the variable",
			env:  map[string]string{envEndpoint: httpsExampleCom4318, envDisabled: trueValue},
		},
		{
			name: "the legacy endpoint element", settings: opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318},
			want: true,
		},
		{
			name:     "the OTLP exporter endpoint",
			settings: opentelemetry.Settings{ExporterOTLPEndpoint: httpsOtlpExampleCom},
			want:     true,
		},
		{
			name:     "disabled by the SDK setting",
			settings: opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318, SDKDisabled: true},
			want:     false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(
				t,
				tt.want,
				opentelemetry.Enabled(func(name string) string { return tt.env[name] }, &tt.settings),
			)
		})
	}
}

// initEnvironment is every variable that Init and the SDK behind it read from the process environment, with the
// value that the error tests start from: a variable of the machine that runs the tests can not change the outcome.
func initEnvironment() map[string]string {
	return map[string]string{
		"OTEL_SDK_DISABLED":                     "false",
		"OTEL_TRACES_EXPORTER":                  exporterOTLP,
		"OTEL_TRACES_SAMPLER":                   "",
		"OTEL_TRACES_SAMPLER_ARG":               "",
		"OTEL_EXPORTER_OTLP_ENDPOINT":           httpsExampleCom4318,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT":    "",
		"OTEL_EXPORTER_OTLP_PROTOCOL":           "http/protobuf",
		"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL":    "",
		"OTEL_RESOURCE_ATTRIBUTES":              "",
		"OTEL_SERVICE_NAME":                     "",
		"JAEGER_SAMPLER_MANAGER_HOST_PORT":      "",
		"JAEGER_SAMPLER_REFRESH_INTERVAL":       "",
		"JAEGER_SAMPLER_MAX_OPERATIONS":         "",
		"OTEL_EXPORTER_OTLP_HEADERS":            "",
		"OTEL_EXPORTER_OTLP_TRACES_HEADERS":     "",
		"OTEL_EXPORTER_OTLP_CERTIFICATE":        "",
		"OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE": "",
		"OTEL_EXPORTER_OTLP_COMPRESSION":        "",
		"OTEL_EXPORTER_OTLP_TRACES_COMPRESSION": "",
		"OTEL_EXPORTER_OTLP_TIMEOUT":            "",
		"OTEL_EXPORTER_OTLP_TRACES_TIMEOUT":     "",
		"OTEL_EXPORTER_OTLP_INSECURE":           "",
		"OTEL_EXPORTER_OTLP_TRACES_INSECURE":    "",
	}
}

// A configuration that can not be turned into providers is reported with the step that failed, and nothing is
// created. t.Setenv: the OpenTelemetry SDK reads OTEL_* from the process environment, every case sets all of them
// (initEnvironment) and overrides the one it is about.
func TestOtelService_Init_Errors(t *testing.T) {
	tests := []struct {
		env            map[string]string
		name           string
		wantErr        string
		wantNotInError string
		settings       opentelemetry.Settings
	}{
		{
			name:           "an unknown span exporter",
			env:            map[string]string{"OTEL_TRACES_EXPORTER": "unknown-exporter"},
			settings:       opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318},
			wantErr:        "initializing OTel exporter",
			wantNotInError: "sampler",
		},
		{
			name: "a refresh interval of the jaeger sampler that is not a duration",
			settings: opentelemetry.Settings{
				OTLPEndpoint: httpsExampleCom4318, Sampler: jaegerRemote, JaegerSamplerRefreshInterval: "soon",
			},
			wantErr:        `initializing OTel sampler: parsing JAEGER_SAMPLER_REFRESH_INTERVAL: time: invalid duration "soon"`,
			wantNotInError: "exporter",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			restoreGlobals(t)

			for k, v := range initEnvironment() {
				t.Setenv(k, v)
			}

			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			svc := opentelemetry.NewOtelService()
			err := svc.Init(t.Context(), &tt.settings)

			require.Error(t, err)
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), tt.wantNotInError, "the error is the one of the step under test")

			svc.Install(logctx.With(t.Context(), slog.New(slog.DiscardHandler)))
			assert.Equal(t, noop.NewTracerProvider(), otel.GetTracerProvider(), "no provider was created")
		})
	}
}

func TestOtelService_InitMetrics_UnknownExporter(t *testing.T) {
	for k, v := range initEnvironment() {
		t.Setenv(k, v)
	}

	t.Setenv("OTEL_METRICS_EXPORTER", "unknown-exporter")

	svc := opentelemetry.NewOtelService()
	err := svc.InitMetrics(t.Context(), &opentelemetry.Settings{OTLPEndpoint: httpsExampleCom4318})

	require.ErrorContains(t, err, "initializing OTel metric exporter")
	assert.Nil(t, svc.MeterProvider())
}
