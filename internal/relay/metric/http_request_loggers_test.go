package metric_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

// TestMetrics_RequestLoggerStats: the counter is there from the start at zero, it follows what the logging middleware
// counts in the stats, and a missing metrics object has no stats.
func TestMetrics_RequestLoggerStats(t *testing.T) {
	t.Parallel()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	const name = "semaphore_http_request_loggers_built_total"

	assert.Equal(t, map[string]float64{name: 0}, series(t, metrics, name))
	require.NotNil(t, metrics.RequestLoggerStats())
	assert.Zero(t, metrics.RequestLoggerStats().LoggersBuilt())
	assert.Same(t, metrics.RequestLoggerStats(), metrics.RequestLoggerStats())

	assert.Nil(t, (*metric.Metrics)(nil).RequestLoggerStats())
	assert.Nil(t, (&metric.Metrics{}).RequestLoggerStats())
}
