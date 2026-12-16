package metric_test

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

const (
	savesHelp = "Writes of the cache directory by result (ok, partial, error); a failed write never stops polling. " +
		"partial is a write that kept only part of the objects because of the byte budget."
	restoreHelp = "Restore of the cache directory at start by result (restored, partial, empty, failed, disabled)."
)

func gatherAll(t *testing.T, status *metric.FlagSourceStatus) map[string][]float64 {
	t.Helper()

	reg := prometheus.NewRegistry()
	_, err := metric.NewFlagSource(reg, func() metric.FlagSourceStatus { return *status })
	require.NoError(t, err)

	families, err := reg.Gather()
	require.NoError(t, err)

	got := map[string][]float64{}

	for _, family := range families {
		for _, sample := range family.GetMetric() {
			if family.GetType().String() == "COUNTER" {
				got[family.GetName()] = append(got[family.GetName()], sample.GetCounter().GetValue())
			} else {
				got[family.GetName()] = append(got[family.GetName()], sample.GetGauge().GetValue())
			}
		}
	}

	return got
}

func TestFlagSource_Collect(t *testing.T) {
	t.Parallel()

	status := metric.FlagSourceStatus{
		Passes: 5, PassFailures: 2, Rereads: 9, RereadsExhausted: 4, FlagSets: 3, Flags: 7, Generation: 4, Invalid: 1,
		IncompleteSources: 1,
		LastPass:          time.Unix(1700000000, 0),
	}

	assert.Equal(t, map[string][]float64{
		"semaphore_flagsource_passes_total":                {5},
		"semaphore_flagsource_pass_failures_total":         {2},
		"semaphore_flagsource_rereads_total":               {9},
		"semaphore_flagsource_rereads_exhausted_total":     {4},
		"semaphore_flagsource_invalid_files":               {1},
		"semaphore_flagsource_incomplete_sources":          {1},
		"semaphore_flagsource_flag_sets":                   {3},
		"semaphore_flagsource_flags":                       {7},
		"semaphore_flagsource_generation":                  {4},
		"semaphore_flagsource_last_pass_timestamp_seconds": {1700000000},
	}, gatherAll(t, &status))
}

func TestFlagSource_Collect_NoPassYet(t *testing.T) {
	t.Parallel()

	got := gatherAll(t, &metric.FlagSourceStatus{})

	assert.Equal(t, []float64{0}, got["semaphore_flagsource_last_pass_timestamp_seconds"])
	assert.NotContains(t, got, "semaphore_flagsource_state_saves_total", "no cache directory, no series")
	assert.NotContains(t, got, "semaphore_flagsource_state_restore_total")
}

// The series of the cache directory: the restore result with its closed set of labels, and the writes by result.
func TestFlagSource_Collect_CacheDirectory(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		want   string
		series string
		state  cachestate.StateStatus
	}{
		{
			name: "restored, three writes, one partial and one failed",
			state: cachestate.StateStatus{
				Enabled: true, Restore: cachestate.RestoreRestored, Saves: 6, SaveErrors: 1, PartialSaves: 2,
			},
			series: "semaphore_flagsource_state_saves_total",
			want: `
# HELP semaphore_flagsource_state_saves_total ` + savesHelp + `
# TYPE semaphore_flagsource_state_saves_total counter
semaphore_flagsource_state_saves_total{result="error"} 1
semaphore_flagsource_state_saves_total{result="ok"} 3
semaphore_flagsource_state_saves_total{result="partial"} 2
`,
		},
		{
			name:   "refused: the restore result alone",
			state:  cachestate.StateStatus{Restore: cachestate.RestoreDisabled},
			series: "semaphore_flagsource_state_restore_total",
			want: `
# HELP semaphore_flagsource_state_restore_total ` + restoreHelp + `
# TYPE semaphore_flagsource_state_restore_total counter
semaphore_flagsource_state_restore_total{result="disabled"} 1
semaphore_flagsource_state_restore_total{result="empty"} 0
semaphore_flagsource_state_restore_total{result="failed"} 0
semaphore_flagsource_state_restore_total{result="partial"} 0
semaphore_flagsource_state_restore_total{result="restored"} 0
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			_, err := metric.NewFlagSource(reg, func() metric.FlagSourceStatus {
				return metric.FlagSourceStatus{State: tt.state}
			})
			require.NoError(t, err)

			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(tt.want), tt.series))
		})
	}
}

func TestFlagSource_Register_Twice(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	status := func() metric.FlagSourceStatus { return metric.FlagSourceStatus{} }

	_, err := metric.NewFlagSource(reg, status)
	require.NoError(t, err)

	_, err = metric.NewFlagSource(reg, status)
	require.Error(t, err)
}
