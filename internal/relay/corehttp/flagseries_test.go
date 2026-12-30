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

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

const (
	evaluationsMetric = "semaphore_flag_evaluations_total"
	bulkFlagMetric    = "semaphore_all_flags_evaluations_with_flag_total"
	steadyFlag        = "bool-flag"
)

const (
	otherObject   = "flags-other"
	revisedSuffix = "# revision "
)

// reloadRun is a rig with an adapter that counts on the registry of its metrics, and the count that each flag must
// have in it.
type reloadRun struct {
	t       *testing.T
	rig     *v2
	adapter *corehttp.Adapter
	metrics *metric.Metrics
	want    map[string]float64
}

// The views of the adapter count on series resolved when the view is made: across reloads that rename a flag the
// registry holds the series of the flags of the current runtime only, and a flag that stays keeps its count.
func TestAdapter_CountWith_SeriesFollowTheRuntime(t *testing.T) {
	t.Parallel()

	const reloads = 12

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	metrics, err := metric.NewMetrics(
		metric.MetricsOpts{EnableBulkMetricFlagNames: true, Version: "", DisableInProcessEvaluation: false},
	)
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

// otherSet is a second flag set of a scenario, with its own flag object.
func otherSet(name string) flagspec.FlagSet {
	return flagspec.FlagSet{Name: name, Sources: []string{otherObject}, APIKeys: []string{otherKey}}
}

func renamed(name string) []byte {
	return []byte(strings.Replace(flagsYAML, changeTenantFlag+":", name+":", 1))
}

func sameNames(revision int) []byte {
	return []byte(flagsYAML + revisedSuffix + strconv.Itoa(revision) + "\n")
}

// The views of a reload that keeps the flag names of a flag set take over its series (nothing is retained or released
// for them); a reload that changes them, or a flag set that goes, hands the series back. Through the real rig and the
// registry: every count lands on one series (none lost, reset or counted twice, also a count made through the
// counters of the view that the reload replaced), a flag is never released while a flag set holds it, and at the end
// the registry holds the series of the flags of the flag sets that are there, no more.
func TestAdapter_CountWith_SeriesAcrossReloads(t *testing.T) {
	t.Parallel()

	type step func(rig *v2)

	both := func(rig *v2) {
		rig.flags[otherObject] = []byte(flagsYAML)
		rig.sets = append(rig.sets, otherSet(otherSetName))
	}

	tests := []struct {
		name  string
		setup step
		steps []step
	}{
		{
			name: "the same names three times then a rename",
			steps: []step{
				func(rig *v2) { rig.flags[flagsObject] = sameNames(1) },
				func(rig *v2) { rig.flags[flagsObject] = sameNames(2) },
				func(rig *v2) { rig.flags[flagsObject] = sameNames(3) },
				func(rig *v2) { rig.flags[flagsObject] = renamed("renamed-flag") },
			},
		},
		{
			name: "A to A prime to B to A",
			steps: []step{
				func(rig *v2) { rig.flags[flagsObject] = sameNames(1) },
				func(rig *v2) { rig.flags[flagsObject] = renamed("flag-b") },
				func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML) },
			},
		},
		{
			name:  "two flag sets with the same flag names, one of them renamed",
			setup: both,
			steps: []step{
				func(rig *v2) { rig.flags[otherObject] = sameNames(1) },
				func(rig *v2) { rig.flags[otherObject] = renamed("only-in-other") },
				func(rig *v2) { rig.flags[flagsObject] = renamed("only-in-tenant") },
			},
		},
		{
			name:  "a flag set removed and added again",
			setup: both,
			steps: []step{
				func(rig *v2) { rig.sets = rig.sets[:1] },
				func(rig *v2) { rig.sets = append(rig.sets, otherSet(otherSetName)) },
			},
		},
		{
			name:  "a flag set renamed with the same flags",
			setup: both,
			steps: []step{
				func(rig *v2) { rig.sets[1].Name = "renamed-set" },
				func(rig *v2) { rig.sets[1].Name = otherSetName },
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := newReloadRun(t)

			if tt.setup != nil {
				tt.setup(run.rig)
				run.reload()
			}

			run.countAll()

			for _, apply := range tt.steps {
				inFlight := run.counters()

				apply(run.rig)
				run.reload()

				for _, counters := range inFlight {
					assert.True(t, counters.CountEvaluation(steadyFlag), "a count through the replaced view")
					assert.True(t, counters.CountBulk(steadyFlag))

					run.want[steadyFlag]++
				}

				run.countAll()
			}

			run.check()
		})
	}
}

func newReloadRun(t *testing.T) *reloadRun {
	t.Helper()

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	metrics, err := metric.NewMetrics(
		metric.MetricsOpts{EnableBulkMetricFlagNames: true, Version: "", DisableInProcessEvaluation: false},
	)
	require.NoError(t, err)

	adapter.CountWith(metrics)

	return &reloadRun{t: t, rig: rig, adapter: adapter, metrics: metrics, want: map[string]float64{}}
}

// reload publishes the files of the rig and waits for the relay to serve them. A flag that no flag set holds any more
// has no series: when it comes back it counts from zero.
func (r *reloadRun) reload() {
	r.t.Helper()

	r.rig.publish(r.t)
	r.rig.poll(r.t)

	live := r.liveFlags()

	for flag := range r.want {
		if !live[flag] {
			delete(r.want, flag)
		}
	}
}

// counters are the counters of the views of the flag sets that the relay serves now.
func (r *reloadRun) counters() []service.FlagCounter {
	var out []service.FlagCounter

	for _, key := range []string{tenantKey, otherKey} {
		flagSet, err := r.adapter.FlagSet(key)
		if err == nil {
			out = append(out, flagSet.Capabilities().Counters)
		}
	}

	return out
}

// liveFlags are the flags that a flag set holds now.
func (r *reloadRun) liveFlags() map[string]bool {
	live := map[string]bool{}

	for _, key := range []string{tenantKey, otherKey} {
		flagSet, err := r.adapter.FlagSet(key)
		if err != nil {
			continue
		}

		flags, flagsErr := flagSet.GetFlagsFromCache()
		require.NoError(r.t, flagsErr)

		for flag := range flags {
			live[flag] = true
		}
	}

	return live
}

// countAll counts every flag of the flag sets that the relay serves now, once, on their current views.
func (r *reloadRun) countAll() {
	for _, key := range []string{tenantKey, otherKey} {
		flagSet, err := r.adapter.FlagSet(key)
		if err != nil {
			continue
		}

		flags, flagsErr := flagSet.GetFlagsFromCache()
		require.NoError(r.t, flagsErr)

		counters := flagSet.Capabilities().Counters

		for flag := range flags {
			assert.True(r.t, counters.CountEvaluation(flag), flag)
			assert.True(r.t, counters.CountBulk(flag), flag)

			r.want[flag]++
		}
	}
}

// check compares the registry with the counts: the series of the flags that the flag sets hold, each with its exact
// count, and no other.
func (r *reloadRun) check() {
	live := r.liveFlags()

	for _, family := range []string{evaluationsMetric, bulkFlagMetric} {
		got := gatherCounters(r.t, r.metrics, family)
		assert.Len(r.t, got, len(live), family)

		for flag := range live {
			assert.InDelta(r.t, r.want[flag], got[family+"{flag_name="+flag+"}"], 0, "%s %s", family, flag)
		}
	}
}
