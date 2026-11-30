package metric_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// series gathers the registry of metrics and returns the value of every series of the named families, keyed by
// the name followed by the sorted labels, like "semaphore_flag_evaluations_total{flag_name=a}".
func series(t *testing.T, metrics *metric.Metrics, names ...string) map[string]float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)

	got := map[string]float64{}

	for _, family := range families {
		if !slices.Contains(names, family.GetName()) {
			continue
		}

		for _, sample := range family.GetMetric() {
			labels := make([]string, 0, len(sample.GetLabel()))
			for _, label := range sample.GetLabel() {
				labels = append(labels, label.GetName()+"="+label.GetValue())
			}

			slices.Sort(labels)

			key := family.GetName()
			if len(labels) > 0 {
				key += "{" + strings.Join(labels, ",") + "}"
			}

			got[key] = sample.GetCounter().GetValue()
		}
	}

	return got
}

func flagSeries(name string, flags ...string) string {
	return fmt.Sprintf("%s{flag_name=%s}", name, strings.Join(flags, ","))
}

func TestMetrics_IncAllFlag(t *testing.T) {
	t.Parallel()

	const (
		total   = "semaphore_all_flag_evaluations_total"
		perFlag = "semaphore_all_flags_evaluations_with_flag_total"
	)

	tests := []struct {
		want  map[string]float64
		name  string
		calls [][]string
		opts  metric.MetricsOpts
	}{
		{
			name:  "counts the calls",
			calls: [][]string{nil, nil, nil},
			want:  map[string]float64{total: 3},
		},
		{
			name:  "flag names ignored by default",
			calls: [][]string{{fixtures.FlagKeyTest}, {fixtures.FlagKeyTest, fixtures.FlagKeyTestSecond}},
			want:  map[string]float64{total: 2},
		},
		{
			name: "flag names counted when enabled",
			opts: metric.MetricsOpts{EnableBulkMetricFlagNames: true},
			calls: [][]string{
				{fixtures.FlagKeyTest},
				{fixtures.FlagKeyTest},
				{fixtures.FlagKeyTest, fixtures.FlagKeyTestSecond},
			},
			want: map[string]float64{
				total: 3,
				flagSeries(perFlag, fixtures.FlagKeyTest):       3,
				flagSeries(perFlag, fixtures.FlagKeyTestSecond): 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics(tt.opts)
			require.NoError(t, err)

			for _, call := range tt.calls {
				metrics.IncAllFlag(call...)
			}

			assert.Equal(t, tt.want, series(t, metrics, total, perFlag))
		})
	}
}

func TestMetrics_IncCollectEvalData(t *testing.T) {
	t.Parallel()

	const name = "semaphore_collect_eval_data_total"

	tests := []struct {
		name  string
		calls []float64
		want  float64
	}{
		{name: "no call", want: 0},
		{name: "sums the events", calls: []float64{123, 2}, want: 125},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			for _, events := range tt.calls {
				metrics.IncCollectEvalData(events)
			}

			assert.Equal(t, map[string]float64{name: tt.want}, series(t, metrics, name))
		})
	}
}

func TestMetrics_IncFlagEvaluation(t *testing.T) {
	t.Parallel()

	const name = "semaphore_flag_evaluations_total"

	tests := []struct {
		want  map[string]float64
		name  string
		flags []string
	}{
		{name: "no flag", want: map[string]float64{}},
		{
			name:  "per flag",
			flags: []string{fixtures.FlagKeyTest, fixtures.FlagKeyTest, fixtures.FlagKeyTestSecond},
			want: map[string]float64{
				flagSeries(name, fixtures.FlagKeyTest):       2,
				flagSeries(name, fixtures.FlagKeyTestSecond): 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			for _, flag := range tt.flags {
				metrics.IncFlagEvaluation(flag)
			}

			assert.Equal(t, tt.want, series(t, metrics, name))
		})
	}

	// a Metrics that was not built by NewMetrics ignores the call
	assert.NotPanics(t, func() { (&metric.Metrics{}).IncFlagEvaluation(fixtures.FlagKeyTest) })
}

func TestMetrics_IncFlagNotFoundEvaluation(t *testing.T) {
	t.Parallel()

	const name = "semaphore_flag_evaluations_total"

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	metrics.IncFlagNotFoundEvaluation()
	metrics.IncFlagNotFoundEvaluation()

	// every flag that is not found is counted in the same series
	assert.Equal(t, map[string]float64{flagSeries(name, metric.FlagNotFoundLabelValue): 2}, series(t, metrics, name))
}

func assertPerFlagCounter(t *testing.T, inc func(metrics *metric.Metrics, flag string), total, byFlag string) {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	inc(metrics, fixtures.FlagKeyTest)
	inc(metrics, fixtures.FlagKeyTestSecond)

	want := map[string]float64{
		total:                                    2,
		flagSeries(byFlag, fixtures.FlagKeyTest): 1,
		flagSeries(byFlag, fixtures.FlagKeyTestSecond): 1,
	}
	assert.Equal(t, want, series(t, metrics, total, byFlag))
}

func assertPlainCounter(t *testing.T, inc func(metrics *metric.Metrics), name string) {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	inc(metrics)
	inc(metrics)
	inc(metrics)

	assert.Equal(t, map[string]float64{name: 3}, series(t, metrics, name))
	assert.NotPanics(t, func() { inc(&metric.Metrics{}) })
}

func TestMetrics_IncFlagCreated(t *testing.T) {
	t.Parallel()

	assertPerFlagCounter(t, (*metric.Metrics).IncFlagCreated,
		"semaphore_flag_create_total", "semaphore_flag_create_by_flag_total")
}

func TestMetrics_IncFlagUpdated(t *testing.T) {
	t.Parallel()

	assertPerFlagCounter(t, (*metric.Metrics).IncFlagUpdated,
		"semaphore_flag_update_total", "semaphore_flag_update_by_flag_total")
}

func TestMetrics_IncFlagDeleted(t *testing.T) {
	t.Parallel()

	assertPerFlagCounter(t, (*metric.Metrics).IncFlagDeleted,
		"semaphore_flag_delete_total", "semaphore_flag_delete_by_flag_total")
}

func TestMetrics_IncFlagChange(t *testing.T) {
	t.Parallel()

	assertPlainCounter(t, (*metric.Metrics).IncFlagChange, "semaphore_flag_changes_total")
}

func TestMetrics_IncForceRefresh(t *testing.T) {
	t.Parallel()

	assertPlainCounter(t, (*metric.Metrics).IncForceRefresh, "semaphore_force_refresh_total")
}

func TestMetrics_IncFlagConfigurationCall(t *testing.T) {
	t.Parallel()

	assertPlainCounter(t, (*metric.Metrics).IncFlagConfigurationCall, "semaphore_flag_configuration_total")
}

func TestMetrics_IncGetManifestCall(t *testing.T) {
	t.Parallel()

	assertPlainCounter(t, (*metric.Metrics).IncGetManifestCall, "semaphore_get_manifest_total")
}

func TestMetrics_IncValidateFlags(t *testing.T) {
	t.Parallel()

	const name = "semaphore_validate_flags_total"

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	metrics.IncValidateFlags(metric.ValidateFlagsOutcomeValid)
	metrics.IncValidateFlags(metric.ValidateFlagsOutcomeValid)
	metrics.IncValidateFlags(metric.ValidateFlagsOutcomeInvalid)
	metrics.IncValidateFlags(metric.ValidateFlagsOutcomeError)

	want := map[string]float64{
		name + "{outcome=valid}":   2,
		name + "{outcome=invalid}": 1,
		name + "{outcome=error}":   1,
	}
	assert.Equal(t, want, series(t, metrics, name))

	// a zero value Metrics must not panic
	assert.NotPanics(t, func() { (&metric.Metrics{}).IncValidateFlags(metric.ValidateFlagsOutcomeValid) })
}

func TestNewMetrics(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		version     string
		wantVersion string
	}{
		{name: "binary version", version: "", wantVersion: ""},
		{name: "version option", version: "1.2.3", wantVersion: "1.2.3"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics(metric.MetricsOpts{Version: tt.version})
			require.NoError(t, err)

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			var versions []string

			for _, family := range families {
				if family.GetName() != "semaphore_build_info" {
					continue
				}

				for _, sample := range family.GetMetric() {
					for _, label := range sample.GetLabel() {
						if label.GetName() == "version" {
							versions = append(versions, label.GetValue())
						}
					}
				}
			}

			assert.Equal(t, []string{tt.wantVersion}, versions)
		})
	}
}
