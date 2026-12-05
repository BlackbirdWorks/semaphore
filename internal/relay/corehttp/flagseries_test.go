package corehttp_test

import (
	"fmt"
	"net/http"
	"slices"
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

	metrics, err := metric.NewMetrics(metric.MetricsOpts{EnableBulkMetricFlagNames: true, Version: ""})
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
		rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, changeTenantFlag+":", name+":", 1))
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

	got, ok := gatherCounters(t, metrics, family)[family+"{flag_name="+flag+"}"]
	require.True(t, ok, "no series %s for %s", family, flag)

	return got
}

// gatherCounters returns the value of every series of the families, keyed by the family and its labels, like
// "semaphore_flag_evaluations_total{flag_name=a}".
func gatherCounters(t *testing.T, metrics *metric.Metrics, families ...string) map[string]float64 {
	t.Helper()

	gathered, err := metrics.Registry.Gather()
	require.NoError(t, err)

	got := map[string]float64{}

	for _, family := range gathered {
		if !slices.Contains(families, family.GetName()) {
			continue
		}

		for _, sample := range family.GetMetric() {
			labels := make([]string, 0, len(sample.GetLabel()))
			for _, label := range sample.GetLabel() {
				labels = append(labels, "{"+label.GetName()+"="+label.GetValue()+"}")
			}

			got[family.GetName()+strings.Join(labels, "")] = sample.GetCounter().GetValue()
		}
	}

	return got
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

// serveFlagRequests sends the requests that the counters below are expected for: single evaluations of both APIs,
// then bulk evaluations of both APIs.
func serveFlagRequests(t *testing.T, rig *v2) {
	t.Helper()

	headers := keyHeader(tenantKey)
	single := `{"context":{"targetingKey":"u","tier":"vip"}}`

	for _, flag := range []string{steadyFlag, steadyFlag, changeTenantFlag, noSuchFlag} {
		status, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+flag, single, headers)
		require.Contains(t, []int{http.StatusOK, http.StatusNotFound}, status, flag)
	}

	// the v1 evaluation counts in the same series
	for flag, fallback := range map[string]string{steadyFlag: "false", changeTenantFlag: `"x"`, noSuchFlag: `"x"`} {
		status, _, _ := do(t, http.MethodPost, rig.url+fmt.Sprintf(pathEval, flag),
			`{"evaluationContext":{"key":"u"},"defaultValue":`+fallback+`}`, headers)
		require.Equal(t, http.StatusOK, status, flag)
	}

	bulks := []struct{ path, body string }{
		{pathOFREPBulk, single},
		{pathOFREPBulk, bulkList(steadyFlag, changeTenantFlag)},
		{pathAllFlags, `{"evaluationContext":{"key":"u","custom":{"tier":"vip"}}}`},
		{pathAllFlags, `{"evaluationContext":{"key":"u","custom":{"semaphore":{"flagList":["` + steadyFlag + `"]}}}}`},
	}
	for _, bulk := range bulks {
		status, _, _ := do(t, http.MethodPost, rig.url+bulk.path, bulk.body, headers)
		require.Equal(t, http.StatusOK, status, bulk.path)
	}
}

// The requests of the relay move the counters as they did before they were resolved with the flag set: the same metric
// names and labels, the same numbers, for the single and the bulk evaluations of both APIs, with the series by flag
// name of the bulk metric on and off.
func TestServer_MetricsCountPerFlagThroughTheViews(t *testing.T) {
	t.Parallel()

	const bulkCallMetric = "semaphore_all_flag_evaluations_total"

	single := map[string]float64{
		evaluationsMetric + "{flag_name=bool-flag}":      3,
		evaluationsMetric + "{flag_name=string-flag}":    2,
		evaluationsMetric + "{flag_name=FLAG_NOT_FOUND}": 2,
		bulkCallMetric: 4,
	}

	tests := []struct {
		want      map[string]float64
		name      string
		bulkNames bool
	}{
		{name: "series by flag name off", want: single},
		{
			name: "series by flag name on", bulkNames: true,
			// two bulk answers of every flag, one of two flags, one of one flag
			want: map[string]float64{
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
			serveFlagRequests(t, rig)

			got := gatherCounters(t, rig.metrics, evaluationsMetric, bulkFlagMetric, bulkCallMetric)

			for key, want := range single {
				assert.InDelta(t, want, got[key], 0, key)
			}

			for key, want := range tt.want {
				assert.InDelta(t, want, got[key], 0, key)
			}

			if !tt.bulkNames {
				for key := range got {
					assert.NotContains(t, key, bulkFlagMetric, "no series by flag name when it is off")
				}
			}
		})
	}
}
