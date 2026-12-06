package metric_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

// TestMetrics_HTTPPanic: every listener and layer is present at zero from the start, a count shows in its own series
// only, and a missing metrics object gives no counter.
func TestMetrics_HTTPPanic(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	want := map[string]float64{
		"semaphore_http_panics_recovered_total{layer=handler,listener=api}":    0,
		"semaphore_http_panics_recovered_total{layer=middleware,listener=api}": 0,
		"semaphore_http_panics_recovered_total{layer=handler,listener=ops}":    1,
		"semaphore_http_panics_recovered_total{layer=middleware,listener=ops}": 0,
	}

	counter := metrics.HTTPPanic(metric.ListenerOps, metric.PanicLayerHandler)
	require.NotNil(t, counter)
	counter.Inc()

	assert.Equal(t, want, series(t, metrics, "semaphore_http_panics_recovered_total"))

	assert.Nil(t, (*metric.Metrics)(nil).HTTPPanic(metric.ListenerAPI, metric.PanicLayerHandler))
	assert.Nil(t, (&metric.Metrics{}).HTTPPanic(metric.ListenerAPI, metric.PanicLayerHandler))
}
