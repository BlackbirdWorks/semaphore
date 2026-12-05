package corehttp_test

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

const (
	evaluationsMetric = "semaphore_flag_evaluations_total"
	bulkFlagMetric    = "semaphore_all_flags_evaluations_with_flag_total"
	steadyFlag        = "bool-flag"
)

// The views of the adapter count on series resolved when the view is made: across reloads that rename a flag the
// registry holds the series of the flags of the current runtime only, and a flag that stays keeps its count.
func TestAdapter_CountWith_SeriesFollowTheRuntime(t *testing.T) {
	t.Parallel()

	const reloads = 12

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	metrics, err := metric.NewMetrics(metric.MetricsOpts{EnableBulkMetricFlagNames: true})
	require.NoError(t, err)

	// the views that were made before the metrics were given count on them too
	adapter.CountWith(metrics)

	count := func(flag string) {
		t.Helper()

		flagSet, setErr := adapter.FlagSet(tenantKey)
		require.NoError(t, setErr)

		counters := flagSet.Capabilities().Counters
		require.NotNil(t, counters)
		assert.True(t, counters.CountEvaluation(flag), flag)
		assert.True(t, counters.CountBulk(flag), flag)
		assert.False(t, counters.CountEvaluation("not-a-flag"))
	}

	count(steadyFlag)

	for gen := 1; gen <= reloads; gen++ {
		name := "renamed-" + strconv.Itoa(gen)
		rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "string-flag:", name+":", 1))
		rig.publish(t)
		rig.poll(t)

		count(name)
		count(steadyFlag)
	}

	// the flags that were counted and are still there: the steady one and the last renamed one
	got, gatherErr := testutil.GatherAndCount(metrics.Registry, evaluationsMetric, bulkFlagMetric)
	require.NoError(t, gatherErr)
	assert.Equal(t, 4, got, "two flags, each with the two series, whatever the number of reloads")

	// the flag that stayed through every reload kept its count
	assert.InDelta(t, float64(reloads+1), counterValue(t, metrics, evaluationsMetric, steadyFlag), 0)
	assert.InDelta(t, float64(reloads+1), counterValue(t, metrics, bulkFlagMetric, steadyFlag), 0)
}

func counterValue(t *testing.T, metrics *metric.Metrics, family, flag string) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)

	for _, fam := range families {
		if fam.GetName() != family {
			continue
		}

		for _, sample := range fam.GetMetric() {
			for _, label := range sample.GetLabel() {
				if label.GetValue() == flag {
					return sample.GetCounter().GetValue()
				}
			}
		}
	}

	t.Fatalf("no series %s for %s", family, flag)

	return 0
}

// An adapter that was given no metrics has views that count nothing on their own: the handlers count by name.
func TestAdapter_WithoutMetrics_ViewsHoldNoCounters(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	flagSet, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	counters := flagSet.Capabilities().Counters
	require.NotNil(t, counters)
	assert.False(t, counters.CountEvaluation(steadyFlag))
	assert.False(t, counters.CountBulk(steadyFlag))
}

// The requests of the relay move the counters as they did before they were resolved with the flag set: the same metric
// names and labels, the same numbers, for the single and the bulk evaluations of both APIs, with the series by flag
// name of the bulk metric on and off.
func TestServer_MetricsCountPerFlagThroughTheViews(t *testing.T) {
	t.Parallel()

	const (
		bulkCallMetric = "semaphore_all_flag_evaluations_total"
		flagCount      = 10
	)

	tests := []struct {
		name      string
		bulkNames bool
		want      map[string]float64
	}{
		{
			name: "series by flag name off",
			want: map[string]float64{
				evaluationsMetric + "{flag_name=bool-flag}":      3,
				evaluationsMetric + "{flag_name=string-flag}":    2,
				evaluationsMetric + "{flag_name=FLAG_NOT_FOUND}": 2,
				bulkCallMetric: 4,
			},
		},
		{
			name: "series by flag name on", bulkNames: true,
			want: map[string]float64{
				evaluationsMetric + "{flag_name=bool-flag}":      3,
				evaluationsMetric + "{flag_name=string-flag}":    2,
				evaluationsMetric + "{flag_name=FLAG_NOT_FOUND}": 2,
				bulkCallMetric: 4,
				// two bulk answers of every flag, one of two flags, one of one flag
				bulkFlagMetric + "{flag_name=bool-flag}":   4,
				bulkFlagMetric + "{flag_name=string-flag}": 3,
				bulkFlagMetric + "{flag_name=json-flag}":   2,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{bulkNames: tt.bulkNames})
			headers := keyHeader(tenantKey)
			single := `{"context":{"targetingKey":"u","tier":"vip"}}`

			for _, flag := range []string{"bool-flag", "bool-flag", "string-flag", "no-such-flag"} {
				status, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+flag, single, headers)
				require.Contains(t, []int{http.StatusOK, http.StatusNotFound}, status, flag)
			}

			// the v1 evaluation counts in the same series
			status, _, _ := do(t, http.MethodPost, rig.url+fmt.Sprintf(pathEval, "bool-flag"),
				`{"evaluationContext":{"key":"u"},"defaultValue":false}`, headers)
			require.Equal(t, http.StatusOK, status)

			status, _, _ = do(t, http.MethodPost, rig.url+fmt.Sprintf(pathEval, "string-flag"),
				`{"evaluationContext":{"key":"u"},"defaultValue":"x"}`, headers)
			require.Equal(t, http.StatusOK, status)

			status, _, _ = do(t, http.MethodPost, rig.url+fmt.Sprintf(pathEval, "no-such-flag"),
				`{"evaluationContext":{"key":"u"},"defaultValue":"x"}`, headers)
			require.Equal(t, http.StatusOK, status)

			bulks := []struct{ path, body string }{
				{pathOFREPBulk, single},
				{pathOFREPBulk, bulkList("bool-flag", "string-flag")},
				{pathAllFlags, `{"evaluationContext":{"key":"u","custom":{"tier":"vip"}}}`},
				{pathAllFlags, `{"evaluationContext":{"key":"u","custom":{"tier":"vip","semaphore":{"flagList":["bool-flag"]}}}}`},
			}
			for _, bulk := range bulks {
				status, _, _ = do(t, http.MethodPost, rig.url+bulk.path, bulk.body, headers)
				require.Equal(t, http.StatusOK, status, bulk.path)
			}

			got := map[string]float64{}

			families, err := rig.metrics.Registry.Gather()
			require.NoError(t, err)

			for _, family := range families {
				if name := family.GetName(); name != evaluationsMetric && name != bulkFlagMetric && name != bulkCallMetric {
					continue
				}

				for _, sample := range family.GetMetric() {
					key := family.GetName()
					for _, label := range sample.GetLabel() {
						key += "{" + label.GetName() + "=" + label.GetValue() + "}"
					}

					got[key] = sample.GetCounter().GetValue()
				}
			}

			// the answers that list every flag count each flag of the file once: the totals of the flags that the
			// requests did not name come from them
			for key, want := range tt.want {
				assert.InDelta(t, want, got[key], 0, key)
			}

			if !tt.bulkNames {
				for key := range got {
					assert.NotContains(t, key, bulkFlagMetric, "no series by flag name when it is off")
				}
			} else {
				assert.GreaterOrEqual(t, len(got), flagCount)
			}
		})
	}
}
