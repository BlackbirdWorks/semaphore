package corehttp_test

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// evalStatsFlag is a flag with one rule; the flags of a test that use the same query share its compiled form.
const applicationJSON = "application/json"

const evalStatsFlag = `
%s:
  variations: {on: true, off: false}
  targeting:
    - {name: rule, query: '%s', variation: on}
  defaultRule: {name: default, variation: off}
`

// bigStatus is a runtime of n flag sets with flagsPerSet flags each; every 500th flag set is degraded.
func bigStatus(count, flagsPerSet int) *flagruntime.Status {
	status := &flagruntime.Status{
		Snapshot: 2, Generation: 1,
		FlagSets: make(map[string]*flagruntime.FlagSetStatus, count),
		Objects:  map[string]*flagruntime.ObjectStatus{"o": {Name: "o", State: flagruntime.ObjectOK}},
	}

	for i := range count {
		state := flagruntime.StateServing
		if i%500 == 0 {
			state = flagruntime.StateDegraded
		}

		name := fmt.Sprintf("set-%05d", i)
		status.FlagSets[name] = &flagruntime.FlagSetStatus{Name: name, State: state, Flags: flagsPerSet}
	}

	return status
}

func collector(current *flagruntime.Status) *corehttp.ConfigCollector {
	return corehttp.NewConfigCollector(&fixedSource{status: relaycore.Status{
		Source: relaycore.SourceStatus{Runtime: current},
	}})
}

// TestConfigCollector_SeriesCount pins that the series of a scrape follow the problems and never the flags,
// that the series by name are capped, and that a runtime is summarised once however often it is scraped.
func TestConfigCollector_SeriesCount(t *testing.T) {
	t.Parallel()

	// 5 gauges + 3 reloads + 3 flag set counts + 5 object counts + 2 rejected + 2 present + 5 states + 1 age + 3
	// dynamic segment counts + 1 summary counter + 2 unknown fields + 1 encoded bytes + 2 state writer + 1 refresh
	// waiting + 4 query gauges + 2 query counters = 42
	const (
		baseSeries = 42
		// namedCap is the cap on the series by name of one kind, as the help of semaphore_resource_status says.
		namedCap = 100
	)

	manyBad := bigStatus(1, 1)

	for i := range 300 {
		name := fmt.Sprintf("bad-%03d", i)
		manyBad.FlagSets[name] = &flagruntime.FlagSetStatus{Name: name, State: flagruntime.StatePending}
	}

	tests := []struct {
		status      *flagruntime.Status
		name        string
		wantSeries  int
		wantSummary float64
	}{
		// 5000 sets: ten are degraded, so ten named series
		{name: "one flag per set", status: bigStatus(5000, 1), wantSeries: baseSeries + 10, wantSummary: 1},
		{name: "thousand flags per set", status: bigStatus(5000, 1000), wantSeries: baseSeries + 10, wantSummary: 1},
		{name: "no flag sets", status: bigStatus(0, 0), wantSeries: baseSeries, wantSummary: 1},
		{name: nameNoRuntime, wantSeries: baseSeries, wantSummary: 0},
		{name: "named series capped", status: manyBad, wantSeries: baseSeries + namedCap, wantSummary: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			col := collector(tt.status)

			assert.Equal(t, tt.wantSeries, testutil.CollectAndCount(col))

			for range 3 {
				assert.InDelta(t, tt.wantSummary, summariesBuilt(t, col), 0)
			}
		})
	}
}

// TestConfigCollector_EncodedBytes pins the gauge of the stored encodings: the sum over the objects of the generation,
// a gauge without labels, 0 when there is no runtime.
func TestConfigCollector_EncodedBytes(t *testing.T) {
	t.Parallel()

	withObjects := bigStatus(0, 0)
	withObjects.Objects["a"] = &flagruntime.ObjectStatus{Name: "a", State: flagruntime.ObjectOK, EncodedBytes: 1000}
	withObjects.Objects["b"] = &flagruntime.ObjectStatus{Name: "b", State: flagruntime.ObjectOK, EncodedBytes: 234}

	tests := []struct {
		status *flagruntime.Status
		name   string
		want   string
	}{
		{name: "objects of the generation", status: withObjects, want: "1234"},
		{name: "no encoding", status: bigStatus(0, 0), want: "0"},
		{name: nameNoRuntime, want: "0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			col := collector(tt.status)

			expected := "# HELP semaphore_config_encoded_bytes Bytes held by the stored encodings of object and array " +
				"variation values in the running generation, each flags object counted once.\n" +
				"# TYPE semaphore_config_encoded_bytes gauge\nsemaphore_config_encoded_bytes " + tt.want + "\n"

			require.NoError(t, testutil.CollectAndCompare(
				col, strings.NewReader(expected), "semaphore_config_encoded_bytes"))
		})
	}
}

// NewConfigCollectorSharing: the readiness and the metrics summarise a runtime once between them. The readiness
// summarises the first runtime; a collector that shares it counts that summary too, a separate one does not.
func TestNewConfigCollectorSharing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		share     bool
		wantBuilt float64
	}{
		{name: nameShared, share: true, wantBuilt: 2},
		{name: "separate", share: false, wantBuilt: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := &fakeStatus{}
			src.set(runtimeStatus(1, 1, serving(), nil))

			ready := corehttp.NewReadiness(src)
			col := corehttp.NewConfigCollector(src)

			if tt.share {
				col = corehttp.NewConfigCollectorSharing(src, ready)
			}

			code, _ := ready.Ready()
			require.Equal(t, http.StatusOK, code)

			// the next runtime is met by the collector only
			src.set(runtimeStatus(2, 2, serving(), nil))

			assert.InDelta(t, tt.wantBuilt, summariesBuilt(t, col), 0)
		})
	}
}

// TestConfigCollector_StateWriter pins the series of the writer of the cache directory: the snapshots that wait, and
// the objects visited so far.
func TestConfigCollector_StateWriter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantWaiting string
		wantIndexed string
		writer      relaycore.StateWriterStats
	}{
		{name: "no cache directory", wantWaiting: "0", wantIndexed: "0"},
		{
			name:        "a write made",
			writer:      relaycore.StateWriterStats{Waiting: 2, Indexed: 40},
			wantWaiting: "2",
			wantIndexed: "40",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			col := corehttp.NewConfigCollector(&fixedSource{work: relaycore.WorkStats{StateWriter: tt.writer}})

			expected := "# HELP semaphore_config_state_objects_indexed_total Objects visited to find the content the " +
				"runtime holds, when the cache directory is written: about one per file and write.\n" +
				"# TYPE semaphore_config_state_objects_indexed_total counter\n" +
				"semaphore_config_state_objects_indexed_total " + tt.wantIndexed + "\n" +
				"# HELP semaphore_config_state_snapshots_waiting Snapshots of the flag data that wait for the engine " +
				"before the cache directory is written. A number that keeps growing means the engine stalls.\n" +
				"# TYPE semaphore_config_state_snapshots_waiting gauge\n" +
				"semaphore_config_state_snapshots_waiting " + tt.wantWaiting + "\n"

			require.NoError(t, testutil.CollectAndCompare(col, strings.NewReader(expected),
				"semaphore_config_state_objects_indexed_total", "semaphore_config_state_snapshots_waiting"))
		})
	}
}

// A relay with a cache directory writes what it serves once the engine applied the content, and counts the objects it
// visited for that: the two objects of the first generation (the flags and the flag sets).
func TestConfigCollector_StateWriterOfACore(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{cacheDir: filepath.Join(t.TempDir(), "state")})

	require.Eventually(
		t,
		func() bool { return rig.core.WorkStats().StateWriter.Indexed > 0 },
		waitBound,
		time.Millisecond,
	)

	assert.Equal(t, relaycore.StateWriterStats{Waiting: 0, Indexed: 2}, rig.core.WorkStats().StateWriter)
}

// The requests a connection refused because of its limit are a counter by connection.
func TestConfigCollector_RefusedRequests(t *testing.T) {
	t.Parallel()

	limits := []relaycore.RequestLimitStatus{
		{Connection: "a", MaxPerSecond: 5, Refused: 3}, {Connection: "b", MaxPerSecond: 1},
	}
	col := corehttp.NewConfigCollector(&fixedSource{status: relaycore.Status{RequestLimits: limits}})

	expected := "# HELP semaphore_connection_requests_refused_total Requests of a connection that were not made " +
		"because its maxRequestsPerSecond was reached, by connection.\n" +
		"# TYPE semaphore_connection_requests_refused_total counter\n" +
		"semaphore_connection_requests_refused_total{connection=\"a\"} 3\n" +
		"semaphore_connection_requests_refused_total{connection=\"b\"} 0\n"

	require.NoError(t, testutil.CollectAndCompare(col, strings.NewReader(expected),
		"semaphore_connection_requests_refused_total"))
}

// evaluationSeries are the series of the evaluation service and the reader, by name.
func evaluationSeries() []string {
	return []string{
		"semaphore_config_refresh_waiting", "semaphore_flag_compiled_queries", "semaphore_flag_parsed_queries",
		"semaphore_flag_validated_queries", "semaphore_flag_scheduled_flags", "semaphore_flag_queries_compiled_total",
		"semaphore_flag_queries_parsed_total",
	}
}

func evalStatsFlags(flags ...[2]string) string {
	var out strings.Builder

	for _, flag := range flags {
		_, _ = out.WriteString(strings.Replace(strings.Replace(evalStatsFlag, "%s", flag[0], 1), "%s", flag[1], 1))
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

// TestDocs_ListsMatchTheCode keeps the page of the probes and the code from drifting: every metric, reason and state of
// the code is on the page, and the page names no config metric the code does not export.
func TestDocs_ListsMatchTheCode(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../docs/userguide/reference/probes.md")
	require.NoError(t, err)

	page := string(raw)

	t.Run("metrics", func(t *testing.T) {
		t.Parallel()

		documented := regexp.MustCompile("`(semaphore_(?:(?:config|resource|object)_[a-z_]+|flags?_rejected(?:_total)?|"+
			"flag_(?:compiled|parsed|validated)_queries|flag_scheduled_flags|flag_queries_(?:compiled|parsed)_total|"+
			"connection_requests_refused_total))`").
			FindAllStringSubmatch(page, -1)

		var got []string

		for _, m := range documented {
			if !slices.Contains(got, m[1]) {
				got = append(got, m[1])
			}
		}

		want := corehttp.MetricNames()

		slices.Sort(got)
		slices.Sort(want)
		assert.Equal(t, want, got)
	})

	t.Run("reasons and states", func(t *testing.T) {
		t.Parallel()

		for _, word := range append(corehttp.Reasons(), corehttp.ReadyStates()...) {
			assert.Contains(t, page, "`"+word+"`", word)
		}
	})
}
