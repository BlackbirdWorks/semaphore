package corehttp_test

import (
	"net/http"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// evalStatsFlag is a flag with one rule; the flags of a test that use the same query share its compiled form.
const applicationJSON = "application/json"

// evaluationSeries are the series of the evaluation service and the reader, by name.
func evaluationSeries() []string {
	return []string{
		"semaphore_config_refresh_waiting", "semaphore_flag_compiled_queries", "semaphore_flag_parsed_queries",
		"semaphore_flag_validated_queries", "semaphore_flag_scheduled_flags", "semaphore_flag_queries_compiled_total",
		"semaphore_flag_queries_parsed_total",
	}
}

const evalStatsFlag = `
%s:
  variations: {on: true, off: false}
  targeting:
    - {name: rule, query: '%s', variation: on}
  defaultRule: {name: default, variation: off}
`

func evalStatsFlags(flags ...[2]string) string {
	var out strings.Builder

	for _, flag := range flags {
		out.WriteString(strings.Replace(strings.Replace(evalStatsFlag, "%s", flag[0], 1), "%s", flag[1], 1))
	}

	return out.String()
}

// TestConfigCollector_EvaluationStats: the series of the evaluation caches follow a known load of a real core. Two
// flags that share a query text are parsed once at load and compiled once at the first evaluation; a reload that
// drops them releases the parsed query, and the totals only grow.
func TestConfigCollector_EvaluationStats(t *testing.T) {
	t.Parallel()

	const (
		vip   = `tier eq "vip"`
		large = `size gt 10`
	)

	rig := newV2With(t, &v2Options{flags: evalStatsFlags([2]string{"a1", vip}, [2]string{"a2", vip})})

	evaluate := func() {
		t.Helper()

		code, _, body := do(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags",
			`{"context":{"targetingKey":"u","tier":"vip","size":12}}`,
			http.Header{"X-Api-Key": {tenantKey}, "Content-Type": {applicationJSON}})
		require.Equal(t, http.StatusOK, code, string(body))
	}

	reload := func(flags string) {
		t.Helper()

		rig.flags[flagsObject] = []byte(flags)
		rig.publish(t)
		rig.tick(t)
		rig.awaitGeneration(t, rig.gen)
	}

	// want lists the figures in the order of evaluationSeries.
	assertSeries := func(want ...float64) {
		t.Helper()

		require.Len(t, want, len(evaluationSeries()))

		for i, name := range evaluationSeries() {
			assert.InDelta(t, want[i], seriesValue(t, rig.metrics.Registry, name), 0, name)
		}
	}

	// loaded, nothing evaluated: the shared query is parsed and compiled once, when the flags are validated
	assertSeries(0, 0, 1, 1, 0, 1, 1)

	// evaluated twice: the evaluations compile nothing more, however many flags and evaluations use the text
	evaluate()
	evaluate()
	assertSeries(0, 0, 1, 1, 0, 1, 1)

	// a third flag with another query adds one parse and one compilation
	reload(evalStatsFlags([2]string{"a1", vip}, [2]string{"a2", vip}, [2]string{"b", large}))
	evaluate()
	assertSeries(0, 0, 2, 2, 0, 2, 2)

	// what the flags that were dropped held is released once the garbage collector ran: the parsed and the compiled
	// queries are then those of the current generation only (large, and the last of the changing flag). The adapter
	// does not hold the generation of the last request any more (it makes its views when a runtime is stored), so the
	// query of the flags of that generation (vip) is released too. The totals never fall.
	reload(evalStatsFlags([2]string{"b", large}))

	for _, query := range []string{`n eq 1`, `n eq 2`, `n eq 3`} {
		reload(evalStatsFlags([2]string{"b", large}, [2]string{"c", query}))
	}

	require.Eventually(t, func() bool {
		runtime.GC()

		stats := rig.core.WorkStats().Evaluation

		return stats.ParsedQueries == 2 && stats.ValidatedQueries == 2
	}, waitBound, time.Millisecond)
	assertSeries(0, 0, 2, 2, 0, 5, 5)

	assert.Zero(t, rig.core.WorkStats().RefreshWaiting)
}

// TestConfigCollector_Evaluation: each figure of the evaluation service is its own series, the gauges and the counters
// apart, and the refresh calls that wait are a gauge.
func TestConfigCollector_Evaluation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
		work relaycore.WorkStats
	}{
		{name: "nothing yet", want: "0 0 0 0 0 0 0"},
		{
			name: "every figure",
			work: relaycore.WorkStats{
				RefreshWaiting: 3,
				Evaluation: flagdef.Stats{
					QueriesCompiled: 11, QueriesParsed: 12, CompiledQueries: 4, ValidatedQueries: 5, ParsedQueries: 6,
					ScheduledFlags: 7,
				},
			},
			want: "3 4 6 5 7 11 12",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			col := corehttp.NewConfigCollector(&fixedSource{work: tt.work})
			values := strings.Fields(tt.want)

			require.Len(t, values, len(evaluationSeries()))

			for i, name := range evaluationSeries() {
				assert.InDelta(t, mustFloat(t, values[i]), seriesValue(t, registryOf(t, col), name), 0, name)
			}
		})
	}
}

func mustFloat(t *testing.T, text string) float64 {
	t.Helper()

	value, err := strconv.ParseFloat(text, 64)
	require.NoError(t, err)

	return value
}

// seriesValue is the value of the one series of a collector with that name.
func seriesValue(t *testing.T, gatherer prometheus.Gatherer, name string) float64 {
	t.Helper()

	families, err := gatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		require.Len(t, family.GetMetric(), 1, name)

		metric := family.GetMetric()[0]
		if counter := metric.GetCounter(); counter != nil {
			return counter.GetValue()
		}

		return metric.GetGauge().GetValue()
	}

	require.FailNow(t, "no such series", name)

	return 0
}

// registryOf registers col in a registry of its own.
func registryOf(t *testing.T, col prometheus.Collector) *prometheus.Registry {
	t.Helper()

	registry := prometheus.NewPedanticRegistry()
	require.NoError(t, registry.Register(col))

	return registry
}

// A scrape reads the work statistics once, however many series it exports from them.
func TestConfigCollector_WorkStatsReadOnce(t *testing.T) {
	t.Parallel()

	src := &fixedSource{work: relaycore.WorkStats{RefreshWaiting: 1}}
	col := corehttp.NewConfigCollector(src)

	_, err := registryOf(t, col).Gather()
	require.NoError(t, err)

	assert.EqualValues(t, 1, src.workCalls.Load())
}

// The status that the probes read does not carry the work statistics: they come from Core.WorkStats, once per
// scrape, so that a probe never waits for the state writer or walks the caches of the evaluation service.
func TestStatus_HasNoWorkStatistics(t *testing.T) {
	t.Parallel()

	status := reflect.TypeFor[relaycore.Status]()

	for _, name := range []string{"StateWriter", "Evaluation", "RefreshWaiting"} {
		_, found := status.FieldByName(name)

		assert.False(t, found, "Status has the field %s", name)
	}

	work := reflect.TypeFor[relaycore.WorkStats]()

	for _, name := range []string{"StateWriter", "Evaluation", "RefreshWaiting"} {
		_, found := work.FieldByName(name)

		assert.True(t, found, "WorkStats has the field %s", name)
	}
}
