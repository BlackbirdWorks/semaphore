package opentelemetry_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
)

// metricNames collects the metrics of the reader and returns their names.
func metricNames(t *testing.T, reader sdkmetric.Reader) []string {
	t.Helper()

	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &data))

	var names []string

	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			names = append(names, m.Name)
		}
	}

	return names
}

func TestInitMetrics(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		conf         opentelemetry.Settings
		wantProvider bool
	}{
		{
			name:         "configured",
			conf:         opentelemetry.Settings{OTLPEndpoint: "http://localhost:4318"},
			wantProvider: true,
		},
		{name: "not configured", conf: opentelemetry.Settings{}},
		{
			name: "disabled by the SDK setting",
			conf: opentelemetry.Settings{OTLPEndpoint: "http://localhost:4318", SDKDisabled: true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reader := sdkmetric.NewManualReader()
			svc := opentelemetry.NewOtelService(opentelemetry.WithMetricReader(reader))
			require.NoError(t, svc.InitMetrics(t.Context(), &tt.conf))

			if !tt.wantProvider {
				assert.Nil(t, svc.MeterProvider(), "nothing is created when OpenTelemetry is not configured")

				return
			}

			require.NotNil(t, svc.MeterProvider())
			// the Go runtime instruments (OpenTelemetry semantic conventions for Go runtime metrics)
			assert.Subset(
				t,
				metricNames(t, reader),
				[]string{"go.memory.used", "go.goroutine.count", "go.processor.limit"},
			)

			// the stop flushes and stops the provider: the reader is shut down
			stopCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			require.NoError(t, svc.Stop(stopCtx))

			var data metricdata.ResourceMetrics
			assert.ErrorIs(t, reader.Collect(t.Context(), &data), sdkmetric.ErrReaderShutdown)
		})
	}
}
