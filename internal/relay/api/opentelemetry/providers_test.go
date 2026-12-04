package opentelemetry_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// Providers are what the clients are built with: the tracer provider decides, and the propagator is the one of the
// relay.
func TestOtelService_Providers(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantFields  []string
		wantEnabled bool
		wantMeter   bool
	}{
		{name: "off", env: map[string]string{envEndpoint: ""}},
		{
			name: "traces and metrics", env: map[string]string{envEndpoint: unreachable}, wantEnabled: true,
			wantMeter: true, wantFields: []string{baggageField, fieldTraceparent, fieldTracestate},
		},
		{
			name: "traces only", env: map[string]string{envEndpoint: unreachable, envMetrics: noneValue},
			wantEnabled: true, wantFields: []string{baggageField, fieldTraceparent, fieldTracestate},
		},
		{
			name: "metrics only: no client is instrumented", env: map[string]string{
				envEndpoint: unreachable, envTraces: noneValue,
			},
		},
		{
			name: "the propagators of the environment",
			env: map[string]string{
				envEndpoint: unreachable, envPropagators: "tracecontext",
			},
			wantEnabled: true, wantMeter: true, wantFields: []string{fieldTraceparent, fieldTracestate},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range environment(tt.env) {
				t.Setenv(name, value)
			}

			svc := opentelemetry.NewOtelService(
				opentelemetry.WithSpanExporter(&recordingExporter{}),
				opentelemetry.WithMetricReader(sdkmetric.NewManualReader()),
			)

			require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))
			require.NoError(t, svc.InitMetrics(t.Context(), &opentelemetry.Settings{}))
			t.Cleanup(func() { assert.NoError(t, svc.Stop(context.WithoutCancel(t.Context()))) })

			providers := svc.Providers()

			assert.Equal(t, tt.wantEnabled, providers.Enabled())
			assert.Equal(t, tt.wantMeter, providers.MeterProvider != nil)

			if !tt.wantEnabled {
				assert.Nil(t, providers.Propagator)

				return
			}

			assert.ElementsMatch(t, tt.wantFields, providers.Propagator.Fields())
		})
	}
}

// The propagator is built once: a name of OTEL_PROPAGATORS that it does not know is reported once, not for each
// request of /info.
func TestOtelService_Propagator_BuiltOnce(t *testing.T) {
	t.Setenv(envEndpoint, unreachable)
	t.Setenv(envPropagators, "tracecontext,nonsense")
	restoreGlobals(t)

	svc := opentelemetry.NewOtelService(opentelemetry.WithSpanExporter(&recordingExporter{}))

	require.NoError(t, svc.Init(t.Context(), &opentelemetry.Settings{}))
	t.Cleanup(func() { assert.NoError(t, svc.Stop(context.WithoutCancel(t.Context()))) })

	logger, logs := slogutil.NewObserver(slog.LevelInfo)
	svc.Install(logctx.With(t.Context(), logger))

	for range 3 {
		_ = svc.Describe(&opentelemetry.Settings{})
		_ = svc.Providers()
	}

	assert.Len(t, logs.All(), 1, "the unknown name is reported when the propagator is built")
	assert.ElementsMatch(
		t,
		[]string{fieldTraceparent, fieldTracestate},
		svc.Describe(&opentelemetry.Settings{}).Propagators,
	)
}

// A setup with metrics only has the error handler of the relay too: the errors of the metric export go to its log.
func TestOtelService_Install_MetricsOnlyErrorHandler(t *testing.T) {
	t.Setenv(envEndpoint, unreachable)
	t.Setenv(envTraces, noneValue)
	restoreGlobals(t)

	svc := opentelemetry.NewOtelService(opentelemetry.WithMetricReader(sdkmetric.NewManualReader()))

	require.NoError(t, svc.InitMetrics(t.Context(), &opentelemetry.Settings{}))
	t.Cleanup(func() { assert.NoError(t, svc.Stop(context.WithoutCancel(t.Context()))) })

	logger, logs := slogutil.NewObserver(slog.LevelInfo)
	svc.Install(logctx.With(t.Context(), logger))
	otel.Handle(errTestError)

	got := logs.All()
	require.Len(t, got, 1)
	assert.Equal(t, "OTel error", got[0].Message)
}
