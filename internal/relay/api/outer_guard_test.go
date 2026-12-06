package api_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	outerMessage    = "panic recovered outside the request middleware"
	panicPathMarker = "/panic-marker"
)

// panicOnMarker is a log handler that panics when a record carries the marker in one of its values: the access log
// writes its record after the handler returned, in a middleware that sits inside the outer guard.
type panicOnMarker struct {
	slog.Handler
	value any
}

func (h panicOnMarker) Handle(ctx context.Context, rec slog.Record) error {
	hit := false

	rec.Attrs(func(attr slog.Attr) bool {
		if strings.Contains(attr.Value.String(), panicPathMarker) {
			hit = true
		}

		return !hit
	})

	if hit {
		panic(h.value)
	}

	return h.Handler.Handle(ctx, rec)
}

func (h panicOnMarker) WithAttrs(attrs []slog.Attr) slog.Handler {
	return panicOnMarker{Handler: h.Handler.WithAttrs(attrs), value: h.value}
}

func (h panicOnMarker) WithGroup(name string) slog.Handler {
	return panicOnMarker{Handler: h.Handler.WithGroup(name), value: h.value}
}

// TestServer_OuterGuard: a panic of a middleware above the recovery (here the access log, through a log handler that
// panics) is recovered, logged once under its own message and counted under the outer label; the request
// that follows is served; the abort panic of net/http passes through.
func TestServer_OuterGuard(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value      any
		name       string
		path       string
		wantAbort  bool
		wantStatus int
		wantOuter  int
	}{
		// the access log writes its record after the answer was sent: the 404 of the unknown path stays, the panic is
		// logged and counted (the 500 for a panic before the first byte cannot be reached without a seam in the chain)
		{name: "panic after the headers", value: "boom", path: panicPathMarker, wantStatus: http.StatusNotFound, wantOuter: 1},
		{name: "no panic", value: "boom", path: healthPath, wantStatus: http.StatusOK},
		{name: "abort passes", value: http.ErrAbortHandler, path: panicPathMarker, wantAbort: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			base, logs := slogutil.NewObserver(slog.LevelDebug)
			logger := slog.New(panicOnMarker{Handler: base.Handler(), value: tt.value})
			conf := testConfig(t)
			conf.settings.MonitoringPort = 1
			srv := newTestServer(t, conf, &service.Services{MonitoringService: okMonitoring{}, Metrics: metrics}, logger)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil)
			rec := httptest.NewRecorder()

			if tt.wantAbort {
				assert.PanicsWithValue(t, http.ErrAbortHandler, func() { srv.OpsHandler().ServeHTTP(rec, req) })

				return
			}

			srv.OpsHandler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.NotContains(t, rec.Body.String(), "boom")

			outer := 0

			for _, entry := range logs.All() {
				if entry.Message == outerMessage {
					outer++

					assert.Equal(t, slog.LevelError, entry.Level)
				}
			}

			assert.Equal(t, tt.wantOuter, outer)

			var counted float64

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			for _, family := range families {
				if family.GetName() != panicsMetric {
					continue
				}

				for _, series := range family.GetMetric() {
					assert.Equal(t, "ops_outer", series.GetLabel()[0].GetValue())

					counted += series.GetCounter().GetValue()
				}
			}

			assert.InDelta(t, float64(tt.wantOuter), counted, 0)

			// the guard did not take the server down: the next request is served
			next := httptest.NewRequestWithContext(t.Context(), http.MethodGet, healthPath, nil)
			again := httptest.NewRecorder()
			srv.OpsHandler().ServeHTTP(again, next)

			assert.Equal(t, http.StatusOK, again.Code)
		})
	}
}
