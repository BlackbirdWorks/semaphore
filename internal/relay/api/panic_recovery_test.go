package api_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	panicRecoveredMessage = "panic recovered"
	panicsMetric          = "semaphore_http_panics_recovered_total"
)

// TestServer_PanicRecovery: a handler that panics is answered with a 500 that does not show the panic, is logged at
// the error level without the query string, and is counted for its listener; a handler that does not panic leaves no
// count and no record.
func TestServer_PanicRecovery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		monitoring   service.Monitoring
		name         string
		wantPanics   float64
		wantStatus   int
		wantPanicLog int
	}{
		{
			name: "panic", monitoring: panicMonitoring{}, wantStatus: http.StatusInternalServerError,
			wantPanics: 1, wantPanicLog: 1,
		},
		{name: "no panic", monitoring: okMonitoring{}, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.settings.MonitoringPort = 1
			srv := newTestServer(t, conf, &service.Services{MonitoringService: tt.monitoring, Metrics: metrics}, logger)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, healthPath+"?token=SECRET-MARKER", nil)
			req.Header.Set("X-Api-Key", "KEY-MARKER")

			rec := httptest.NewRecorder()
			srv.OpsHandler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.NotContains(t, rec.Body.String(), "boom")

			var got float64

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			for _, family := range families {
				if family.GetName() != panicsMetric {
					continue
				}

				for _, series := range family.GetMetric() {
					assert.Equal(t, "ops", series.GetLabel()[0].GetValue())

					got += series.GetCounter().GetValue()
				}
			}

			assert.InDelta(t, tt.wantPanics, got, 0)

			var panicLogs int

			for _, entry := range logs.All() {
				if entry.Message == panicRecoveredMessage {
					panicLogs++

					assert.NotContains(t, fmt.Sprint(entry.Attrs), "SECRET-MARKER", entry.Message)
					assert.NotContains(t, fmt.Sprint(entry.Attrs), "KEY-MARKER", entry.Message)

					assert.Equal(t, slog.LevelError, entry.Level)
				}
			}

			assert.Equal(t, tt.wantPanicLog, panicLogs)
		})
	}
}
