package metric_test

import (
	"testing"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
)

func TestDirect_Collect(t *testing.T) {
	t.Parallel()

	status := directsource.Status{
		Rounds: 5, Failures: 2, FlagSets: 3, Flags: 7, LastRound: time.Unix(1700000000, 0),
		Invalid: []directsource.Problem{{File: "src/a.yaml", Reason: "x"}},
	}

	reg := prom.NewRegistry()
	_, err := metric.NewDirect(reg, func() directsource.Status { return status })
	require.NoError(t, err)

	families, err := reg.Gather()
	require.NoError(t, err)

	got := map[string]float64{}

	for _, family := range families {
		require.Len(t, family.GetMetric(), 1)

		sample := family.GetMetric()[0]
		if family.GetType().String() == "COUNTER" {
			got[family.GetName()] = sample.GetCounter().GetValue()
		} else {
			got[family.GetName()] = sample.GetGauge().GetValue()
		}
	}

	assert.Equal(t, map[string]float64{
		"semaphore_direct_rounds_total":                 5,
		"semaphore_direct_round_failures_total":         2,
		"semaphore_direct_invalid_files":                1,
		"semaphore_direct_flag_sets":                    3,
		"semaphore_direct_flags":                        7,
		"semaphore_direct_last_round_timestamp_seconds": 1700000000,
	}, got)
}
