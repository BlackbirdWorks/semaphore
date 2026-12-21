package opentelemetry_test

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	keyExporter      = "exporter"
	keyEndpoint      = "endpoint"
	keySource        = "source"
	keySampler       = "sampler"
	keySamplerSource = "sampler_source"
	keyProtocol      = "protocol"
	protoHTTP        = "http/protobuf"
	fieldTraceparent = "traceparent"
	fieldTracestate  = "tracestate"
	exporterOTLP     = "otlp"
	protoGRPC        = "grpc"
	srcEnvironment   = "environment"
	srcBootstrap     = "bootstrap"
	srcDefault       = "default"
	fromFile         = "from-file"
	signalOff        = "off"
	ratioSampler     = "traceidratio"
	collectorURL     = "http://collector:4318"
	collectorHost    = "collector:4318"
	exampleHost      = "collector.example:4318"
	samplerDefault   = "parentbased_always_on"
	bogusEndpoint    = "https://bogus.com:4317"
)

// started runs the start of the service as the startup wiring does, and returns what the start line holds.
func started(t *testing.T, settings *opentelemetry.Settings) (map[string]any, string) {
	t.Helper()

	opentelemetry.ExportEnvironment(os.Getenv, settings)

	svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))

	require.NoError(t, svc.Init(t.Context(), settings))
	require.NoError(t, svc.InitMetrics(t.Context(), settings))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Stop(t.Context()) })

	described := svc.Describe(settings)

	var out bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&out, nil))
	logger.LogAttrs(t.Context(), slog.LevelInfo, "OpenTelemetry", opentelemetry.LogAttrs(&described)...)

	var line map[string]any

	require.NoError(t, json.Unmarshal(out.Bytes(), &line, jsonkit.Lenient()))

	infoJSON, err := json.Marshal(described, jsonkit.Wire())
	require.NoError(t, err)

	return line, string(infoJSON)
}

// The start line says whether OpenTelemetry is on and how, and /info says the same: the host and port of the endpoint,
// never a path, a query, a header or a credential.
func TestOtelService_Describe(t *testing.T) {
	tests := []struct {
		wantMetrics any
		wantTraces  map[string]any
		env         map[string]string
		name        string
		wantReason  string
		settings    opentelemetry.Settings
		wantEnabled bool
	}{
		{name: "off", wantReason: "no endpoint or exporter configured"},
		{
			name: "off by OTEL_SDK_DISABLED", env: map[string]string{envDisabled: trueValue, envEndpoint: unreachable},
			wantReason: "OTEL_SDK_DISABLED=true",
		},
		{
			name: "on by the bootstrap file",
			settings: opentelemetry.Settings{
				OTLPEndpoint: "https://collector.example:4318/v1/traces?token=secret",
			},
			wantEnabled: true,
			wantTraces: map[string]any{
				keyExporter:      exporterOTLP,
				keyProtocol:      protoHTTP,
				keyEndpoint:      exampleHost,
				keySource:        srcBootstrap,
				keySampler:       samplerDefault,
				keySamplerSource: srcDefault,
			},
			wantMetrics: map[string]any{
				keyExporter: exporterOTLP,
				keyProtocol: protoHTTP,
				keyEndpoint: exampleHost,
				keySource:   srcBootstrap,
			},
		},
		{
			name: "on by the exporter endpoint of the bootstrap file",
			settings: opentelemetry.Settings{
				ExporterOTLPEndpoint: "https://collector.example:4318/v1/traces?token=secret",
			},
			wantEnabled: true,
			wantTraces: map[string]any{
				keyExporter:      exporterOTLP,
				keyProtocol:      protoHTTP,
				keyEndpoint:      exampleHost,
				keySource:        srcBootstrap,
				keySampler:       samplerDefault,
				keySamplerSource: srcDefault,
			},
			wantMetrics: map[string]any{
				keyExporter: exporterOTLP,
				keyProtocol: protoHTTP,
				keyEndpoint: exampleHost,
				keySource:   srcBootstrap,
			},
		},
		{
			name: "on by the environment", env: map[string]string{
				envEndpoint: "http://user:" + testsecret.Decode(
					"cGFzcw==",
				) + "@env-collector:4317/path?q=secret", envProtocol: protoGRPC,
				envSampler: ratioSampler, envSamplerArg: "0.5", envService: fromEnv,
			},
			wantEnabled: true,
			wantTraces: map[string]any{
				keyExporter:      exporterOTLP,
				keyProtocol:      protoGRPC,
				keyEndpoint:      "env-collector:4317",
				keySource:        srcEnvironment,
				keySampler:       "traceidratio(0.5)",
				keySamplerSource: srcEnvironment,
			},
			wantMetrics: map[string]any{
				keyExporter: exporterOTLP,
				keyProtocol: protoGRPC,
				keyEndpoint: "env-collector:4317",
				keySource:   srcEnvironment,
			},
		},
		{
			name:        "grpc without an endpoint: the default port of grpc",
			env:         map[string]string{envTraces: exporterOTLP, envProtocol: protoGRPC},
			wantEnabled: true,
			wantTraces: map[string]any{
				keyExporter:      exporterOTLP,
				keyProtocol:      protoGRPC,
				keyEndpoint:      "localhost:4317",
				keySource:        srcEnvironment,
				keySampler:       samplerDefault,
				keySamplerSource: srcDefault,
			},
			wantMetrics: signalOff,
		},
		{
			name: "a sampler the SDK does not know runs as its default",
			env: map[string]string{
				envEndpoint: collectorURL,
				envSampler:  "bogus",
				envMetrics:  noneValue,
			},
			wantEnabled: true,
			wantTraces: map[string]any{
				keyExporter: exporterOTLP, keyProtocol: protoHTTP, keyEndpoint: collectorHost,
				keySource: srcEnvironment, keySampler: samplerDefault, keySamplerSource: srcEnvironment,
				"sampler_configured": "bogus",
			},
			wantMetrics: signalOff,
		},
		{
			name: "a bad ratio runs as 1",
			env: map[string]string{
				envEndpoint:   collectorURL,
				envSampler:    ratioSampler,
				envSamplerArg: "abc",
				envMetrics:    noneValue,
			},
			wantEnabled: true,
			wantTraces: map[string]any{
				keyExporter: exporterOTLP, keyProtocol: protoHTTP, keyEndpoint: collectorHost,
				keySource: srcEnvironment, keySampler: "traceidratio(1)", keySamplerSource: srcEnvironment,
				"sampler_configured": "traceidratio(abc)",
			},
			wantMetrics: signalOff,
		},
		{
			name:        "traces on, metrics none",
			env:         map[string]string{envEndpoint: collectorURL, envMetrics: noneValue},
			wantEnabled: true,
			wantTraces: map[string]any{
				keyExporter:      exporterOTLP,
				keyProtocol:      protoHTTP,
				keyEndpoint:      collectorHost,
				keySource:        srcEnvironment,
				keySampler:       samplerDefault,
				keySamplerSource: srcDefault,
			},
			wantMetrics: signalOff,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range environment(tt.env) {
				t.Setenv(name, value)
			}

			line, info := started(t, &tt.settings)

			assert.Equal(t, "OpenTelemetry", line["msg"])
			assert.Equal(t, tt.wantEnabled, line["enabled"])

			serialized, err := json.Marshal(line, jsonkit.Wire())
			require.NoError(t, err)

			for _, secret := range []string{"secret", "pass", "user", "/v1/traces", "/path"} {
				assert.NotContains(t, info, secret)
				assert.NotContains(t, string(serialized), secret)
			}

			if !tt.wantEnabled {
				assert.Equal(t, tt.wantReason, line["reason"])
				assert.JSONEq(t, `{"enabled":false,"reason":"`+tt.wantReason+`"}`, info)

				return
			}

			assert.Equal(t, tt.wantTraces, line["traces"])
			assert.Equal(t, tt.wantMetrics, line["metrics"])
			assert.Equal(t, []any{baggageField, fieldTraceparent, fieldTracestate}, line["propagators"])
			assert.Contains(t, info, `"enabled":true`)
		})
	}
}

// The SDK logs through logr: with the logger of the relay at the debug level its messages are shown, at the info
// level nothing of it is.
func TestOtelService_Install_SDKLogger(t *testing.T) {
	tests := []struct {
		name       string
		level      slog.Level
		wantShown  bool
		tracesNone bool
	}{
		{name: "debug shows the messages of the SDK", level: slog.LevelDebug, wantShown: true},
		{name: "info shows none", level: slog.LevelInfo},
		{name: "metrics only: debug shows the messages", level: slog.LevelDebug, wantShown: true, tracesNone: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := map[string]string{envEndpoint: unreachable}
			if tt.tracesNone {
				env[envTraces] = noneValue
			}

			for name, value := range environment(env) {
				t.Setenv(name, value)
			}

			restoreGlobals(t)

			var out bytes.Buffer

			logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: tt.level}))
			svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))

			require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))
			svc.Install(logctx.With(t.Context(), logger))

			if tt.tracesNone {
				// no tracer provider: the logger of the SDK is the one of the relay all the same
				metrics := opentelemetry.NewOtelService(opentelemetry.WithMetricReader(sdkmetric.NewManualReader()))

				require.NoError(t, metrics.InitMetrics(t.Context(), &opentelemetry.Settings{}))
				assert.Contains(t, out.String(), "MeterProvider created")
				require.NoError(t, metrics.Stop(t.Context()))

				return
			}

			// a tracer provider that is created after the install says so, at the info level of the SDK (debug for the relay)
			second := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))

			require.NoError(t, second.Init(t.Context(), &opentelemetry.Settings{}))
			require.NoError(t, second.Stop(t.Context()))

			assert.Equal(t, tt.wantShown, bytes.Contains(out.Bytes(), []byte("TracerProvider created")))
			assert.Empty(t, bytes.Count(out.Bytes(), []byte(`"level":"INFO"`))*boolInt(!tt.wantShown))
			require.NoError(t, svc.Stop(t.Context()))
		})
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}

	return 0
}
