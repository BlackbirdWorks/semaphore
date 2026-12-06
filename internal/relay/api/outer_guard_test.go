package api_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const unknownPathName = "/no-such-route"

// panicOnWarn is a log handler that panics when it is asked about the warning level while it is armed: the access log
// asks it after the answer of an unknown path was sent, in a middleware that sits inside the outer guard.
type panicOnWarn struct {
	slog.Handler

	armed *atomic.Bool
	value any
}

func (h panicOnWarn) Enabled(ctx context.Context, level slog.Level) bool {
	if level == slog.LevelWarn && h.armed.Load() {
		panic(h.value)
	}

	return h.Handler.Enabled(ctx, level)
}

func (h panicOnWarn) WithAttrs(attrs []slog.Attr) slog.Handler {
	return panicOnWarn{Handler: h.Handler.WithAttrs(attrs), armed: h.armed, value: h.value}
}

func (h panicOnWarn) WithGroup(name string) slog.Handler {
	return panicOnWarn{Handler: h.Handler.WithGroup(name), armed: h.armed, value: h.value}
}

// panicSeries returns the count of every series of the panics counter, keyed "listener/layer".
func panicSeries(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()

	families, err := registry.Gather()
	require.NoError(t, err)

	out := map[string]float64{}

	for _, family := range families {
		if family.GetName() != panicsMetric {
			continue
		}

		labels := map[string]string{}

		for _, series := range family.GetMetric() {
			for _, label := range series.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}

			out[labels["listener"]+"/"+labels["layer"]] = series.GetCounter().GetValue()
		}
	}

	return out
}

// TestServer_OuterGuard: a panic of a middleware above the recovery (here the access log, through a log handler that
// panics) is recovered, logged once under its own message and counted under the outer label; the request that
// follows is served; the abort panic of net/http passes through.
func TestServer_OuterGuard(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value     any
		name      string
		path      string
		wantAbort bool
		wantOuter int
		wantCode  int
	}{
		// the access log writes its record after the answer was sent: the 404 of the unknown path stays, the panic is
		// logged and counted (a 500 for a panic before the first byte needs a seam in the chain)
		{name: "panic after the headers", value: "boom", path: unknownPathName, wantCode: 404, wantOuter: 1},
		{name: "no panic", value: "boom", path: healthPath, wantCode: http.StatusOK},
		{name: "abort passes", value: http.ErrAbortHandler, path: unknownPathName, wantAbort: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			base, logs := slogutil.NewObserver(slog.LevelDebug)
			armed := &atomic.Bool{}
			logger := slog.New(panicOnWarn{Handler: base.Handler(), armed: armed, value: tt.value})
			conf := testConfig(t)
			conf.settings.MonitoringPort = 1
			services := &service.Services{MonitoringService: okMonitoring{}, Metrics: metrics}
			srv := newTestServer(t, conf, services, logger)

			armed.Store(true)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil)
			rec := httptest.NewRecorder()

			if tt.wantAbort {
				assert.PanicsWithValue(t, http.ErrAbortHandler, func() { srv.OpsHandler().ServeHTTP(rec, req) })

				return
			}

			srv.OpsHandler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantCode, rec.Code)
			assert.NotContains(t, rec.Body.String(), "boom")

			outer := 0

			for _, entry := range logs.All() {
				if entry.Message == panicguard.MessageOutside {
					outer++

					assert.Equal(t, slog.LevelError, entry.Level)
				}
			}

			assert.Equal(t, tt.wantOuter, outer)

			series := panicSeries(t, metrics.Registry)
			assert.InDelta(t, float64(tt.wantOuter), series["ops/middleware"], 0)
			assert.InDelta(t, 0, series["ops/handler"], 0)

			// the guard did not take the server down: the next request is served
			armed.Store(false)

			again := httptest.NewRecorder()
			next := httptest.NewRequestWithContext(t.Context(), http.MethodGet, healthPath, nil)
			srv.OpsHandler().ServeHTTP(again, next)

			assert.Equal(t, http.StatusOK, again.Code)
		})
	}
}
