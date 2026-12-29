package metric_test

import (
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
)

const (
	evaluations = "semaphore_flag_evaluations_total"
	bulkByFlag  = "semaphore_all_flags_evaluations_with_flag_total"
	bulkCalls   = "semaphore_all_flag_evaluations_total"
)

func newMetrics(t *testing.T, bulkNames bool) *metric.Metrics {
	t.Helper()

	metrics, err := metric.NewMetrics(
		metric.MetricsOpts{EnableBulkMetricFlagNames: bulkNames, Version: "", DisableInProcessEvaluation: false},
	)
	require.NoError(t, err)

	return metrics
}

func names(flags ...string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for _, flag := range flags {
			if !yield(flag) {
				return
			}
		}
	}
}

// A count on a resolved series reads the same values in the registry as the count by name: same names, same labels,
// same numbers, for the single evaluation and the bulk one, with the series by flag name on and off.
func TestFlagSeries_CountsLikeCountsByName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		single    []string
		bulk      []string
		bulkNames bool
	}{
		{name: "single, bulk names off", single: []string{"a", "a", "b"}, bulk: []string{"a", "b"}},
		{
			name: "single, bulk names on", single: []string{"a", "a", "b"}, bulk: []string{"a", "b", "c"},
			bulkNames: true,
		},
		{name: "bulk only, names on", bulk: []string{"c", "a", "c"}, bulkNames: true},
		{name: "nothing counted", bulkNames: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			byName, resolved := newMetrics(t, tt.bulkNames), newMetrics(t, tt.bulkNames)
			set := resolved.RetainFlagSeries(0, names("a", "b", "c"))

			for _, flag := range tt.single {
				byName.IncFlagEvaluation(flag)
				require.True(t, set.CountEvaluation(flag), flag)
			}

			byName.IncAllFlag(tt.bulk...)
			resolved.IncAllFlagCall()

			if resolved.ShouldCollectBulkMetrics() {
				for _, flag := range tt.bulk {
					require.True(t, set.CountBulk(flag), flag)
				}
			}

			families := []string{evaluations, bulkByFlag, bulkCalls}
			assert.Equal(t, series(t, byName, families...), series(t, resolved, families...))
		})
	}
}

// A flag that is never counted has no series, as it had none before.
func TestFlagSeries_SeriesAreMadeByTheFirstCount(t *testing.T) {
	t.Parallel()

	metrics := newMetrics(t, true)
	set := metrics.RetainFlagSeries(0, names("a", "b"))

	assert.Empty(t, series(t, metrics, evaluations, bulkByFlag))

	require.True(t, set.CountEvaluation("a"))
	assert.Equal(t, map[string]float64{flagSeries(evaluations, "a"): 1}, series(t, metrics, evaluations, bulkByFlag))

	assert.False(t, set.CountEvaluation("not-held"), "a flag that the set does not hold is left to the caller")
	assert.False(t, set.CountBulk("not-held"))
	assert.Equal(t, map[string]float64{flagSeries(evaluations, "a"): 1}, series(t, metrics, evaluations, bulkByFlag))
}

func TestFlagSeries_NothingToCountOn(t *testing.T) {
	t.Parallel()

	var none *metric.FlagSeries

	assert.False(t, none.CountEvaluation("a"))
	assert.False(t, none.CountBulk("a"))
	assert.NotPanics(t, none.Release)

	var zero *metric.Metrics

	assert.Nil(t, zero.RetainFlagSeries(0, names("a")))
	assert.Nil(t, (&metric.Metrics{}).RetainFlagSeries(0, names("a")), "metrics that were not built are not counted on")
}

// A flag that two flag sets hold has one series: it stays while one of them holds it, and goes with the last one.
func TestFlagSeries_ReleaseKeepsWhatAnotherSetHolds(t *testing.T) {
	t.Parallel()

	metrics := newMetrics(t, true)
	first := metrics.RetainFlagSeries(0, names("shared", "only-first"))
	second := metrics.RetainFlagSeries(0, names("shared", "only-second", "shared"))

	for _, set := range []*metric.FlagSeries{first, second} {
		require.True(t, set.CountEvaluation("shared"))
		require.True(t, set.CountBulk("shared"))
	}

	require.True(t, first.CountEvaluation("only-first"))
	require.True(t, second.CountEvaluation("only-second"))

	first.Release()
	first.Release() // a second call does nothing

	assert.Equal(t, map[string]float64{
		flagSeries(evaluations, "shared"):      2,
		flagSeries(bulkByFlag, "shared"):       2,
		flagSeries(evaluations, "only-second"): 1,
	}, series(t, metrics, evaluations, bulkByFlag))

	second.Release()

	assert.Empty(t, series(t, metrics, evaluations, bulkByFlag))
}

// A request that began before a swap still holds the set that was released: a flag that was removed counts nothing and
// makes no series again, a flag that the next generation holds is counted.
func TestFlagSeries_ReleasedSetNeverMakesASeriesAgain(t *testing.T) {
	t.Parallel()

	metrics := newMetrics(t, true)
	old := metrics.RetainFlagSeries(0, names("stays", "goes"))
	next := metrics.RetainFlagSeries(0, names("stays"))

	old.Release()

	assert.True(t, old.CountEvaluation("goes"), "held by the set: handled, there is nothing to count on")
	assert.True(t, old.CountBulk("goes"))
	assert.True(t, old.CountEvaluation("stays"))
	assert.True(t, next.CountEvaluation("stays"))

	want := map[string]float64{flagSeries(evaluations, "stays"): 2}
	assert.Equal(t, want, series(t, metrics, evaluations, bulkByFlag))
}

// Over many reloads with flags that change their names, the registry holds the series of the flags of the current
// generation only: the series of the names that went are deleted.
func TestFlagSeries_SeriesAreBoundedOverReloads(t *testing.T) {
	t.Parallel()

	const (
		reloads   = 1000
		perReload = 5
	)

	metrics := newMetrics(t, true)

	var current *metric.FlagSeries

	for gen := range reloads {
		flags := make([]string, 0, perReload)
		for i := range perReload {
			flags = append(flags, "flag-"+strconv.Itoa(gen)+"-"+strconv.Itoa(i))
		}

		// the new generation is held before the old one is released, as the adapter does
		next := metrics.RetainFlagSeries(0, slices.Values(flags))
		for _, flag := range flags {
			require.True(t, next.CountEvaluation(flag))
			require.True(t, next.CountBulk(flag))
		}

		current.Release()

		current = next

		if gen%100 == 0 {
			assert.LessOrEqual(t, len(series(t, metrics, evaluations, bulkByFlag)), 2*perReload, "reload %d", gen)
		}
	}

	left := series(t, metrics, evaluations, bulkByFlag)
	assert.Len(t, left, 2*perReload)

	for key := range maps.Keys(left) {
		assert.Contains(t, key, "flag-"+strconv.Itoa(reloads-1)+"-", key)
	}
}

// Counting, retaining and releasing at the same time (run with -race): the counts that land are exact for the flags
// that stay.
func TestFlagSeries_ConcurrentCountAndReload(t *testing.T) {
	t.Parallel()

	const (
		counters = 8
		each     = 500
		reloads  = 200
	)

	metrics := newMetrics(t, true)
	stable := metrics.RetainFlagSeries(0, names("stable"))

	var group sync.WaitGroup

	for range counters {
		group.Go(func() {
			for range each {
				stable.CountEvaluation("stable")
				stable.CountBulk("stable")
			}
		})
	}

	group.Go(func() {
		for gen := range reloads {
			churn := metrics.RetainFlagSeries(0, names("stable", "churn-"+strconv.Itoa(gen)))
			churn.CountEvaluation("churn-" + strconv.Itoa(gen))
			churn.Release()
		}
	})

	group.Wait()

	got := series(t, metrics, evaluations, bulkByFlag)
	assert.InDelta(t, float64(counters*each), got[flagSeries(evaluations, "stable")], 0)
	assert.InDelta(t, float64(counters*each), got[flagSeries(bulkByFlag, "stable")], 0)
	assert.Len(t, got, 2)
}

func TestMetrics_IncBulkFlagAndCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want      map[string]float64
		name      string
		bulkNames bool
	}{
		{name: "names off", want: map[string]float64{bulkCalls: 1}},
		{
			name: "names on", bulkNames: true,
			want: map[string]float64{bulkCalls: 1, flagSeries(bulkByFlag, "a"): 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics := newMetrics(t, tt.bulkNames)
			metrics.IncAllFlagCall()
			metrics.IncBulkFlag("a")
			metrics.IncBulkFlag("a")

			assert.Equal(t, tt.want, series(t, metrics, bulkCalls, bulkByFlag))
		})
	}
}

// A set holds exactly the flags it was made for: a generation with the same flags takes it over, any other does not,
// and a released set is not taken over.
func TestFlagSeries_Holds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		names   []string
		size    int
		release bool
		want    bool
	}{
		{name: "the same flags", size: 2, names: []string{"b", "a"}, want: true},
		{name: "one more flag", size: 3, names: []string{"a", "b", "c"}},
		{name: "one flag less", size: 1, names: []string{"a"}},
		{name: "one flag renamed", size: 2, names: []string{"a", "c"}},
		{name: "names that are not distinct are outside the contract", size: 2, names: []string{"a", "a"}, want: true},
		{name: "a released set", release: true, size: 2, names: []string{"a", "b"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := newMetrics(t, false).RetainFlagSeries(2, names("a", "b"))
			if tt.release {
				set.Release()
			}

			assert.Equal(t, tt.want, set.Holds(tt.size, names(tt.names...)))
		})
	}

	var none *metric.FlagSeries

	assert.False(t, none.Holds(0, names()))
}

// TestMetrics_IncFlagNotFoundEvaluation_ResetsOnRelease verifies releasing a flag named FLAG_NOT_FOUND
// invalidates the cached not-found counter so subsequent missing-flag increments still reach exported metrics.
func TestMetrics_IncFlagNotFoundEvaluation_ResetsOnRelease(t *testing.T) {
	t.Parallel()

	metrics := newMetrics(t, false)
	metrics.IncFlagNotFoundEvaluation()

	set := metrics.RetainFlagSeries(1, names(metric.FlagNotFoundLabelValue))
	require.True(t, set.CountEvaluation(metric.FlagNotFoundLabelValue))
	set.Release()

	metrics.IncFlagNotFoundEvaluation()

	got := series(t, metrics, evaluations)
	assert.InDelta(t, 1.0, got[flagSeries(evaluations, metric.FlagNotFoundLabelValue)], 0)
}
