package metric_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
)

func TestMetrics_IncTLSReloadFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		incs int
		want float64
	}{
		{name: "never", incs: 0, want: 0},
		{name: "twice", incs: 2, want: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			for range tt.incs {
				metrics.IncTLSReloadFailure()
			}

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			got := -1.0

			for _, family := range families {
				if family.GetName() == "semaphore_tls_certificate_reload_failures_total" {
					got = family.GetMetric()[0].GetCounter().GetValue()
				}
			}

			assert.InDelta(t, tt.want, got, 0)
		})
	}
}
