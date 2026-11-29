package metric_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func TestMetrics_SetTLSCertificateExpiry(t *testing.T) {
	t.Parallel()

	end := clocktest.Instant().Add(24 * time.Hour)

	tests := []struct {
		name       string
		sets       map[string]time.Time
		wantSeries map[string]float64
	}{
		{name: "none", wantSeries: map[string]float64{}},
		{
			name: "two listeners", sets: map[string]time.Time{"api": end, "ops": end.Add(time.Hour)},
			wantSeries: map[string]float64{"api": float64(end.Unix()), "ops": float64(end.Add(time.Hour).Unix())},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			for listener, notAfter := range tt.sets {
				metrics.SetTLSCertificateExpiry(listener, notAfter)
			}

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			got := map[string]float64{}

			for _, family := range families {
				if family.GetName() != "semaphore_tls_certificate_expiry_timestamp_seconds" {
					continue
				}

				for _, m := range family.GetMetric() {
					got[m.GetLabel()[0].GetValue()] = m.GetGauge().GetValue()
				}
			}

			assert.Equal(t, tt.wantSeries, got)
		})
	}

	// a Metrics that was not built by NewMetrics ignores the call
	assert.NotPanics(t, func() { (&metric.Metrics{}).SetTLSCertificateExpiry("api", end) })
}
