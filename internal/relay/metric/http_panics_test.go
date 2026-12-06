package metric_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

// TestMetrics_IncHTTPPanic: every listener and layer is present at zero from the start, a count shows in its own series
// only, and a missing metrics object counts nothing.
func TestMetrics_IncHTTPPanic(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	want := map[string]float64{
		"semaphore_http_panics_recovered_total{layer=handler,listener=api}":    0,
		"semaphore_http_panics_recovered_total{layer=middleware,listener=api}": 0,
		"semaphore_http_panics_recovered_total{layer=handler,listener=ops}":    1,
		"semaphore_http_panics_recovered_total{layer=middleware,listener=ops}": 0,
	}

	metrics.IncHTTPPanic(metric.ListenerOps, metric.PanicLayerHandler)

	assert.Equal(t, want, series(t, metrics, "semaphore_http_panics_recovered_total"))

	assert.NotPanics(t, func() {
		(*metric.Metrics)(nil).IncHTTPPanic(metric.ListenerAPI, metric.PanicLayerHandler)
		(&metric.Metrics{}).IncHTTPPanic(metric.ListenerAPI, metric.PanicLayerHandler)
	})
}
