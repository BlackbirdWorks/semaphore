package api_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	registerFailedMessage = "recovered panics counter"
	internalServerError   = "Internal Server Error"
)

// TestServer_PanicBody: the 500 of a recovered handler panic has the standard body; with debug on the body carries the
// panic as the error field, which is the library behaviour that the troubleshooting page states.
func TestServer_PanicBody(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		debug     bool
		wantError bool
	}{
		{name: "debug off", debug: false},
		{name: "debug on", debug: true, wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, _ := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.settings.MonitoringPort = 1
			conf.settings.Debug = tt.debug
			services := &service.Services{MonitoringService: panicMonitoring{}, Metrics: metrics}
			srv := newTestServer(t, conf, services, logger)

			rec := httptest.NewRecorder()
			srv.OpsHandler().
				ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, healthPath, nil))

			assert.Equal(t, http.StatusInternalServerError, rec.Code)
			assert.Contains(t, rec.Body.String(), "Internal Server Error")

			if tt.wantError {
				assert.Contains(t, rec.Body.String(), "panic: boom")
			} else {
				assert.NotContains(t, rec.Body.String(), "boom")
			}
		})
	}
}

// TestServer_PanicCounterSharedMetrics: two servers built on the same metrics object register nothing twice (no error
// record), and both count into the one series.
func TestServer_PanicCounterSharedMetrics(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)

	for range 2 {
		conf := testConfig(t)
		conf.settings.MonitoringPort = 1
		srv := newTestServer(t, conf, &service.Services{MonitoringService: panicMonitoring{}, Metrics: metrics}, logger)

		rec := httptest.NewRecorder()
		srv.OpsHandler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, healthPath, nil))

		assert.Equal(t, http.StatusInternalServerError, rec.Code)
	}

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, registerFailedMessage)
	}

	series := panicSeries(t, metrics.Registry)
	assert.InDelta(t, 2, series["ops"], 0)
	assert.InDelta(t, 0, series["api"], 0)
	assert.Len(t, series, 2)
}

type panicAfterWriteStream struct {
	emptySSE

	panicVal         string
	writeBeforePanic bool
}

func (s panicAfterWriteStream) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	if s.writeBeforePanic {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("partial"))
	}

	panic(s.panicVal)
}

// A handler panic is counted whether it happens before or after headers are sent, and logged panic values are capped.
func TestServer_Handler_PanicRecovery(t *testing.T) {
	t.Parallel()

	huge := strings.Repeat("X", 2048)
	multibyte := strings.Repeat("é", 1100)

	tests := []struct {
		name             string
		panicVal         string
		wantBodySubstr   string
		wantStatus       int
		wantPanics       float64
		wantLogRunes     int
		writeBeforePanic bool
	}{
		{
			name:             "panic after writing response is still counted and capped",
			panicVal:         huge,
			writeBeforePanic: true,
			wantStatus:       http.StatusOK,
			wantBodySubstr:   "partial",
			wantPanics:       1,
			wantLogRunes:     1024,
		},
		{
			name:           "panic before writing returns 500 and is counted and capped",
			panicVal:       huge,
			wantStatus:     http.StatusInternalServerError,
			wantBodySubstr: internalServerError,
			wantPanics:     1,
			wantLogRunes:   1024,
		},
		{
			name:           "panic value of multi-byte characters is cut on a character boundary",
			panicVal:       multibyte,
			wantStatus:     http.StatusInternalServerError,
			wantBodySubstr: internalServerError,
			wantPanics:     1,
			wantLogRunes:   1024,
		},
		{
			name:           "panic value within the bound is logged whole",
			panicVal:       "short value",
			wantStatus:     http.StatusInternalServerError,
			wantBodySubstr: internalServerError,
			wantPanics:     1,
			wantLogRunes:   len("short value"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			conf := testConfig(t)
			conf.flags = newDefaultFlags(t, nil)
			services := &service.Services{
				Metrics: metrics,
				SSEService: panicAfterWriteStream{
					panicVal:         tt.panicVal,
					writeBeforePanic: tt.writeBeforePanic,
				},
			}
			srv := newTestServer(t, conf, services, logger)

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stream/v1/sse/flag/change", nil)
			srv.Handler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantBodySubstr)
			assert.InDelta(t, tt.wantPanics, panicSeries(t, metrics.Registry)[metric.ListenerAPI], 0)

			var panicAttr string

			for _, entry := range logs.All() {
				if entry.Message == "panic recovered" {
					panicAttr, _ = entry.ContextMap()["panic"].(string)
				}
			}

			require.NotEmpty(t, panicAttr)
			assert.Equal(t, tt.wantLogRunes, utf8.RuneCountInString(panicAttr))
		})
	}
}
