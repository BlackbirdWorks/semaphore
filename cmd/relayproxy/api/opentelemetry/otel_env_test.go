package opentelemetry_test

import (
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/opentelemetry"
)

const (
	envDisabled        = "OTEL_SDK_DISABLED"
	envTraces          = "OTEL_TRACES_EXPORTER"
	envSampler         = "OTEL_TRACES_SAMPLER"
	envSamplerArg      = "OTEL_TRACES_SAMPLER_ARG"
	envPropagators     = "OTEL_PROPAGATORS"
	envService         = "OTEL_SERVICE_NAME"
	envResource        = "OTEL_RESOURCE_ATTRIBUTES"
	envMetricsEndpoint = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"
	envTracesEndpoint  = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	envTimeout         = "OTEL_EXPORTER_OTLP_TIMEOUT"
	envTracesProtocol  = "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"
	envMetricsProtocol = "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"
	envProtocol        = "OTEL_EXPORTER_OTLP_PROTOCOL"
	envHeaders         = "OTEL_EXPORTER_OTLP_HEADERS"
	envMetrics         = "OTEL_METRICS_EXPORTER"
	envEndpoint        = "OTEL_EXPORTER_OTLP_ENDPOINT"
	unreachable        = "http://127.0.0.1:1"
	noneValue          = "none"
	baggageField       = "baggage"
	fromEnv            = "from-env"
)

// standardVariables are the OpenTelemetry variables that these tests set: all are cleared first, so that the
// environment of the machine never leaks into a case. The tests change the environment of the process (t.Setenv):
// they run one after the other, and they change no global state of OpenTelemetry.
func standardVariables() []string {
	return []string{
		envDisabled, envEndpoint, envTracesEndpoint,
		envMetricsEndpoint, envTraces, envMetrics, envSampler,
		envSamplerArg, envPropagators, envService, envResource,
		envProtocol, envHeaders, envTimeout,
		envTracesProtocol, envMetricsProtocol,
	}
}

// environment is the variables of a case: every standard variable cleared, then the ones the case sets. The test sets
// them with t.Setenv.
func environment(set map[string]string) map[string]string {
	out := make(map[string]string, len(standardVariables())+len(set))

	for _, name := range standardVariables() {
		out[name] = ""
	}

	maps.Copy(out, set)

	return out
}

// withEndpoint adds an endpoint to the variables: it switches OpenTelemetry on.
func withEndpoint(env map[string]string) map[string]string {
	out := map[string]string{envEndpoint: unreachable}
	maps.Copy(out, env)

	return out
}

// The standard ways to switch OpenTelemetry on and off: with none of them it stays off, the relay does not export to
// localhost by default.
func TestOtelService_Environment_SwitchOn(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		settings    opentelemetry.Settings
		wantTraces  bool
		wantMetrics bool
	}{
		{name: "nothing set: off"},
		{
			name: "the endpoint of the file", settings: opentelemetry.Settings{OTLPEndpoint: unreachable},
			wantTraces: true, wantMetrics: true,
		},
		{
			name: "the general endpoint", env: map[string]string{envEndpoint: unreachable},
			wantTraces: true, wantMetrics: true,
		},
		{
			name:       "the endpoint of the traces alone",
			env:        map[string]string{envTracesEndpoint: unreachable},
			wantTraces: true,
		},
		{
			name: "the endpoint of the metrics alone", env: map[string]string{envMetricsEndpoint: unreachable},
			wantMetrics: true,
		},
		{name: "an exporter of the traces alone", env: map[string]string{envTraces: "console"}, wantTraces: true},
		{
			name: "OTEL_SDK_DISABLED turns everything off", env: map[string]string{
				envEndpoint: unreachable, envDisabled: "true",
			},
		},
		{
			name: "the traces exporter none turns the traces off", env: map[string]string{
				envEndpoint: unreachable, envTraces: noneValue,
			},
			wantMetrics: true,
		},
		{
			name: "the metrics exporter none turns the metrics off", env: map[string]string{
				envEndpoint: unreachable, envMetrics: noneValue,
			},
			wantTraces: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range environment(tt.env) {
				t.Setenv(name, value)
			}

			svc := opentelemetry.NewOtelService()

			require.NoError(t, svc.Init(t.Context(), &tt.settings))
			require.NoError(t, svc.InitMetrics(t.Context(), &tt.settings))

			assert.Equal(t, tt.wantTraces, svc.TracerProvider() != nil)
			assert.Equal(t, tt.wantTraces, opentelemetry.Enabled(&tt.settings))
			assert.Equal(t, tt.wantMetrics, svc.MeterProvider() != nil)

			_ = svc.Stop(t.Context())
		})
	}
}

// startedSpan starts and ends a root span (or a child of a span that is not sampled) with the providers of the service,
// and tells whether it recorded.
func startedSpan(t *testing.T, svc *opentelemetry.OtelService, unsampledParent bool) bool {
	t.Helper()

	ctx := t.Context()

	if unsampledParent {
		ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, Remote: true,
		}))
	}

	_, span := svc.TracerProvider().Tracer("test").Start(ctx, "op")

	recording := span.IsRecording()
	span.End()

	return recording
}

// The sampler variables are read by the SDK; the variable wins over the file; with neither the SDK default
// (parentbased_always_on) applies.
func TestOtelService_Environment_Sampler(t *testing.T) {
	tests := []struct {
		name            string
		env             map[string]string
		sampler         string
		exportFile      bool
		unsampledParent bool
		wantRecording   bool
	}{
		{name: "the default samples a root", wantRecording: true},
		{name: "the default follows a parent that is not sampled", unsampledParent: true},
		{name: "the variable", env: map[string]string{envSampler: samplerAlwaysOff}},
		{
			name: "the variable and its argument",
			env:  map[string]string{envSampler: "traceidratio", envSamplerArg: "0"},
		},
		{
			name: "the variable wins over the file", env: map[string]string{envSampler: samplerAlwaysOff},
			sampler: "always_on", exportFile: true,
		},
		{name: "the file when there is no variable", sampler: samplerAlwaysOff, exportFile: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range environment(withEndpoint(tt.env)) {
				t.Setenv(name, value)
			}

			settings := &opentelemetry.Settings{Sampler: tt.sampler}
			if tt.exportFile {
				opentelemetry.ExportEnvironment(settings)
			}

			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))

			require.NoError(t, svc.Init(t.Context(), settings))

			assert.Equal(t, tt.wantRecording, startedSpan(t, &svc, tt.unsampledParent))
			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

// OTEL_PROPAGATORS is read by the official autoprop package.
func TestOtelService_Environment_Propagators(t *testing.T) {
	tests := []struct {
		name       string
		env        map[string]string
		wantFields []string
	}{
		{name: "the default", wantFields: []string{fieldTraceparent, fieldTracestate, baggageField}},
		{name: "b3", env: map[string]string{envPropagators: "b3"}, wantFields: []string{"b3"}},
		{
			name: "several", env: map[string]string{envPropagators: "tracecontext,baggage,b3multi"},
			wantFields: []string{
				fieldTraceparent, fieldTracestate, baggageField, "x-b3-traceid", "x-b3-spanid", "x-b3-sampled",
				"x-b3-flags",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range environment(withEndpoint(tt.env)) {
				t.Setenv(name, value)
			}

			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))

			require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))
			assert.ElementsMatch(t, tt.wantFields, svc.Describe(&opentelemetry.Settings{}).Propagators)
			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

// OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES win over the settings of the file, as the SDK defines them.
func TestOtelService_Environment_Resource(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantService string
		wantEnv     string
	}{
		{name: "the file", wantService: "from-file"},
		{
			name: "the variable wins over the file", env: map[string]string{envService: fromEnv},
			wantService: fromEnv,
		},
		{
			name:        "service.name of the attributes wins over the file",
			env:         map[string]string{envResource: "service.name=from-attrs,deployment.environment=prod"},
			wantService: "from-attrs", wantEnv: "prod",
		},
		{
			name: "OTEL_SERVICE_NAME wins over the attributes",
			env: map[string]string{
				envService: fromEnv, envResource: "service.name=from-attrs",
			},
			wantService: fromEnv,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range environment(withEndpoint(tt.env)) {
				t.Setenv(name, value)
			}

			exporter := &recordingExporter{}
			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(exporter))

			require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{ServiceName: "from-file"}))

			startedSpan(t, &svc, false)
			require.NoError(t, svc.Stop(t.Context()))

			resource := exporter.resource()
			require.Contains(t, resource, "service.name")
			assert.Equal(t, tt.wantService, resource["service.name"].AsString())

			if tt.wantEnv != "" {
				assert.Equal(t, tt.wantEnv, resource["deployment.environment"].AsString())
			}
		})
	}
}

// The exporter variables are read by autoexport: the protocol and the headers reach a collector.
func TestOtelService_Environment_Exporter(t *testing.T) {
	var (
		mu      sync.Mutex
		paths   []string
		headers []string
		types   []string
	)

	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)

		mu.Lock()

		paths = append(paths, r.URL.Path)
		headers = append(headers, r.Header.Get("X-Test-Key"))
		types = append(types, r.Header.Get("Content-Type"))

		mu.Unlock()

		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	for name, value := range environment(nil) {
		t.Setenv(name, value)
	}

	t.Setenv(envEndpoint, collector.URL)
	t.Setenv(envProtocol, protoHTTP)
	t.Setenv(envHeaders, "x-test-key=abc")
	t.Setenv(envMetrics, noneValue)

	svc := opentelemetry.NewOtelService()

	require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))

	startedSpan(t, &svc, false)
	require.NoError(t, svc.Stop(t.Context()))

	mu.Lock()
	defer mu.Unlock()

	require.NotEmpty(t, paths)
	assert.Equal(t, "/v1/traces", paths[0])
	assert.Equal(t, "abc", headers[0])
	assert.Equal(t, "application/x-protobuf", types[0])
}
