package metric_test

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// countingCollector exposes a gauge that increases at every collection, like a collector with a side effect.
type countingCollector struct {
	desc  *prometheus.Desc
	calls atomic.Int64
}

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
			opts: metric.MetricsOpts{
				DisableInProcessEvaluation: false,
				EnableBulkMetricFlagNames:  true,
				Version:                    "",
			},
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

func TestMetrics_IncBulkNotModified(t *testing.T) {
	t.Parallel()

	const name = "semaphore_all_flag_not_modified_total"

	tests := []struct {
		name  string
		calls int
	}{
		{name: "no call"},
		{name: "counts the 304 answered without an evaluation", calls: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			for range tt.calls {
				metrics.IncBulkNotModified()
			}

			assert.InDelta(t, float64(tt.calls), series(t, metrics, name)[name], 0)
		})
	}

	// the zero value counts nothing and does not panic
	new(metric.Metrics).IncBulkNotModified()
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

// buildVersions returns the version label of every sample of the build info.
func buildVersions(families []*dto.MetricFamily) []string {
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

	return versions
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

			metrics, err := metric.NewMetrics(metric.MetricsOpts{
				DisableInProcessEvaluation: false,
				Version:                    tt.version,
				EnableBulkMetricFlagNames:  false,
			})
			require.NoError(t, err)

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			versions := buildVersions(families)

			assert.Equal(t, []string{tt.wantVersion}, versions)
		})
	}
}

func TestMetrics_Gatherer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		exposeLegacy bool
	}{
		{name: "semaphore series only by default", exposeLegacy: false},
		{name: "legacy series next to the semaphore ones", exposeLegacy: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			m, err := metric.NewMetrics()
			require.NoError(t, err)
			m.IncFlagEvaluation("my-flag")
			m.IncGetManifestCall()

			families, err := m.Gatherer(tt.exposeLegacy).Gather()
			require.NoError(t, err)

			names := map[string]float64{}

			for _, family := range families {
				var sum float64
				for _, metricValue := range family.GetMetric() {
					sum += metricValue.GetCounter().GetValue()
				}

				names[family.GetName()] = sum
			}

			assert.InDelta(t, 1.0, names["semaphore_flag_evaluations_total"], 0)
			assert.InDelta(t, 1.0, names["semaphore_get_manifest_total"], 0)
			assert.Contains(t, names, "semaphore_build_info")
			assert.Contains(t, names, "go_goroutines", "metrics of the Go runtime are never renamed")

			if tt.exposeLegacy {
				assert.InDelta(t, 1.0, names["gofeatureflag_flag_evaluations_total"], 0)
				assert.InDelta(t, 1.0, names["gofeatureflag_get_manifest_total"], 0)
				assert.Contains(t, names, "gofeatureflag_build_info")
				assert.NotContains(t, names, "gofeatureflag_go_goroutines")
			} else {
				assert.NotContains(t, names, "gofeatureflag_flag_evaluations_total")
				assert.NotContains(t, names, "gofeatureflag_build_info")
			}
		})
	}
}

func (c *countingCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *countingCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(c.calls.Add(1)))
}

func TestMetrics_GathererCollectsOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		exposeLegacy bool
	}{
		{name: "semaphore series only", exposeLegacy: false},
		{name: "with the legacy series", exposeLegacy: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			collector := &countingCollector{
				desc: prometheus.NewDesc("semaphore_counting", "a collection counter", nil, nil),
			}
			require.NoError(t, metrics.Registry.Register(collector))

			families, err := metrics.Gatherer(tt.exposeLegacy).Gather()
			require.NoError(t, err)

			assert.Equal(t, int64(1), collector.calls.Load(), "a scrape collects once")

			values := map[string]float64{}

			names := make([]string, 0, len(families))
			for _, f := range families {
				names = append(names, f.GetName())
				if len(f.GetMetric()) == 1 && f.GetMetric()[0].GetGauge() != nil {
					values[f.GetName()] = f.GetMetric()[0].GetGauge().GetValue()
				}
			}

			assert.IsIncreasing(t, names, "the families are sorted by name")
			assert.InDelta(t, 1.0, values["semaphore_counting"], 0)

			if tt.exposeLegacy {
				assert.InDelta(t, 1.0, values["gofeatureflag_counting"], 0, "both names carry the same collection")
			}
		})
	}
}

func TestMetrics_RenamedMetricsKeepTheirLegacyNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		inc          func(m *metric.Metrics)
		wantName     string
		wantLegacy   string
		wantNotNamed string
	}{
		{
			name:         "per flag update",
			inc:          func(m *metric.Metrics) { m.IncFlagUpdated("f") },
			wantName:     "semaphore_flag_update_by_flag_total",
			wantLegacy:   "gofeatureflag_flag_update",
			wantNotNamed: "semaphore_flag_update",
		},
		{
			name:         "per flag delete",
			inc:          func(m *metric.Metrics) { m.IncFlagDeleted("f") },
			wantName:     "semaphore_flag_delete_by_flag_total",
			wantLegacy:   "gofeatureflag_flag_delete",
			wantNotNamed: "semaphore_flag_delete",
		},
		{
			name:         "per flag create",
			inc:          func(m *metric.Metrics) { m.IncFlagCreated("f") },
			wantName:     "semaphore_flag_create_by_flag_total",
			wantLegacy:   "gofeatureflag_flag_create",
			wantNotNamed: "semaphore_flag_create",
		},
		{
			name:         "force refresh",
			inc:          func(m *metric.Metrics) { m.IncForceRefresh() },
			wantName:     "semaphore_force_refresh_total",
			wantLegacy:   "gofeatureflag_force_refresh",
			wantNotNamed: "semaphore_force_refresh",
		},
		{
			name:         "bulk evaluations with flag names",
			inc:          func(m *metric.Metrics) { m.IncAllFlag("f") },
			wantName:     "semaphore_all_flags_evaluations_with_flag_total",
			wantLegacy:   "gofeatureflag_all_flags_evaluations_total_with_flag",
			wantNotNamed: "semaphore_all_flags_evaluations_total_with_flag",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics(metric.MetricsOpts{
				DisableInProcessEvaluation: false,
				EnableBulkMetricFlagNames:  true,
				Version:                    "",
			})
			require.NoError(t, err)
			tt.inc(metrics)

			families, err := metrics.Gatherer(true).Gather()
			require.NoError(t, err)

			names := map[string]bool{}
			for _, f := range families {
				names[f.GetName()] = true
			}

			assert.True(t, names[tt.wantName], tt.wantName)
			assert.True(t, names[tt.wantLegacy], tt.wantLegacy)
			assert.False(t, names[tt.wantNotNamed], tt.wantNotNamed)
		})
	}
}

func TestMetrics_SetTLSCertificateExpiry(t *testing.T) {
	t.Parallel()

	end := clocktest.Instant().Add(24 * time.Hour)

	tests := []struct {
		sets       map[string]time.Time
		wantSeries map[string]float64
		name       string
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

func TestMetrics_IncTLSReloadFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		incs int
		want float64
	}{
		{name: "never", incs: 0, want: 0},
		{name: "twice", incs: 2, want: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			for range tt.incs {
				metrics.IncTLSReloadFailure()
			}

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			got := -1.0

			for _, family := range families {
				if family.GetName() == "semaphore_tls_certificate_reload_failures_total" {
					got = family.GetMetric()[0].GetCounter().GetValue()
				}
			}

			assert.InDelta(t, tt.want, got, 0)
		})
	}
}

// The answers sent from typed metadata are counted; metrics that were not made (the zero value) count nothing.
func TestMetrics_IncTypedMetadataAnswer(t *testing.T) {
	t.Parallel()

	const name = "semaphore_ofrep_typed_metadata_answers_total"

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	assert.InDelta(t, 0, series(t, metrics, name)[name], 0)

	metrics.IncTypedMetadataAnswer()
	metrics.IncTypedMetadataAnswer()
	assert.InDelta(t, 2, series(t, metrics, name)[name], 0)

	assert.NotPanics(t, (&metric.Metrics{}).IncTypedMetadataAnswer)
}
