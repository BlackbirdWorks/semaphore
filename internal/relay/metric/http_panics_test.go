package metric_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

// TestMetrics_IncHTTPPanic: both listeners are present at zero from the start, a count shows in its own series
// only, and a missing metrics object counts nothing.
func TestMetrics_IncHTTPPanic(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	want := map[string]float64{
		"semaphore_http_panics_recovered_total{listener=api}": 0,
		"semaphore_http_panics_recovered_total{listener=ops}": 1,
	}

	metrics.IncHTTPPanic(metric.ListenerOps)

	assert.Equal(t, want, series(t, metrics, "semaphore_http_panics_recovered_total"))

	assert.NotPanics(t, func() {
		(*metric.Metrics)(nil).IncHTTPPanic(metric.ListenerAPI)
		(&metric.Metrics{}).IncHTTPPanic(metric.ListenerAPI)
	})
}
