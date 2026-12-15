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

// panicOutcome is what a request to a handler that may panic leaves: the answer, the count of the listener, the
// series of the panics counter and the records of the panic.
type panicOutcome struct {
	series    map[string]float64
	body      string
	panicLogs []slog.Level
	status    int
}

// TestServer_PanicRecovery: a handler that panics is answered with a 500 that does not show the panic (unless the
// debug level is on, which puts it in the error field of the body), is logged at the error level without the query
// string or the key, and is counted for its listener; a handler that does not panic leaves no count and no record.
func TestServer_PanicRecovery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		monitoring service.Monitoring
		name       string
		want       panicOutcome
		debug      bool
	}{
		{
			name: "panic, details off", monitoring: panicMonitoring{},
			want: panicOutcome{
				status:    http.StatusInternalServerError,
				body:      `{"message":"Internal Server Error"}` + "\n",
				panicLogs: []slog.Level{slog.LevelError},
				series:    map[string]float64{nameAPI: 0, nameOps: 1},
			},
		},
		{
			name: "panic, details on", monitoring: panicMonitoring{}, debug: true,
			want: panicOutcome{
				status:    http.StatusInternalServerError,
				body:      `{"message":"Internal Server Error","error":"panic: boom"}` + "\n",
				panicLogs: []slog.Level{slog.LevelError},
				series:    map[string]float64{nameAPI: 0, nameOps: 1},
			},
		},
		{
			name: "no panic", monitoring: okMonitoring{},
			want: panicOutcome{
				status: http.StatusOK,
				body:   `{"initialized":true}` + "\n",
				series: map[string]float64{nameAPI: 0, nameOps: 0},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.settings.MonitoringPort = 1
			conf.settings.Debug = tt.debug
			srv := newTestServer(t, conf, &service.Services{MonitoringService: tt.monitoring, Metrics: metrics}, logger)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, healthPath+"?token=SECRET-MARKER", nil)
			req.Header.Set("X-Api-Key", "KEY-MARKER")

			rec := httptest.NewRecorder()
			srv.OpsHandler().ServeHTTP(rec, req)

			got := panicOutcome{status: rec.Code, body: rec.Body.String(), series: panicSeries(t, metrics.Registry)}

			for _, entry := range logs.FilterMessage(panicRecoveredMessage).All() {
				got.panicLogs = append(got.panicLogs, entry.Level)

				assert.NotContains(t, fmt.Sprint(entry.Attrs), "SECRET-MARKER", entry.Message)
				assert.NotContains(t, fmt.Sprint(entry.Attrs), "KEY-MARKER", entry.Message)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}
