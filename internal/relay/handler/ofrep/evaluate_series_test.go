package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	unknownFlag      = "unknown-flag"
	evaluationMetric = "semaphore_flag_evaluations_total"
	bulkFlagMetric   = "semaphore_all_flags_evaluations_with_flag_total"
)

// seriesCounts returns the value of every series of a family, by the value of its flag_name label.
func seriesCounts(t *testing.T, metrics *metric.Metrics, family string) map[string]float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)

	got := map[string]float64{}

	for _, fam := range families {
		if fam.GetName() != family {
			continue
		}

		for _, sample := range fam.GetMetric() {
			got[sample.GetLabel()[0].GetValue()] = sample.GetCounter().GetValue()
		}
	}

	return got
}

// A flag set that has a series for a flag takes the count of it: the metric is not counted by name for that flag, and
// is for every flag the flag set holds no series for.
func Test_Evaluate_CountsOnTheSeriesOfTheFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		held         []string
		wantOnSeries []string
		wantByName   map[string]float64
		flagKeys     []string
	}{
		{
			name: "a held flag", held: []string{numberFlag}, flagKeys: []string{numberFlag, numberFlag},
			wantOnSeries: []string{numberFlag, numberFlag}, wantByName: map[string]float64{},
		},
		{
			name: "a flag that is not held is counted by name", held: []string{numberFlag},
			flagKeys: []string{numberFlag, targetingKeyRule}, wantOnSeries: []string{numberFlag},
			wantByName: map[string]float64{targetingKeyRule: 1},
		},
		{
			name: "a flag that is not found is counted in its own series", held: []string{unknownFlag},
			flagKeys: []string{unknownFlag}, wantByName: map[string]float64{metric.FlagNotFoundLabelValue: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := relaymock.NewCountedSets(t, configFlagsLocation, tt.held...)
			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(sets, metrics, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

			body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
			require.NoError(t, err)

			for _, flagKey := range tt.flagKeys {
				req := httptest.NewRequestWithContext(t.Context(),
					http.MethodPost, ofrepEvaluatePrefix+flagKey, strings.NewReader(string(body)))
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
				mux.ServeHTTP(httptest.NewRecorder(), req)
			}

			assert.Equal(t, tt.wantOnSeries, served().Evaluations())
			assert.Equal(t, tt.wantByName, seriesCounts(t, metrics, evaluationMetric))
		})
	}
}

// A bulk evaluation counts each flag of the answer on the series of the flag set when the metric has a series by flag
// name, and by name for the flags without one; with the series off it counts the call only.
func Test_BulkEvaluate_CountsOnTheSeriesOfTheFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		bulkNames bool
	}{
		{name: "series by flag name on", bulkNames: true},
		{name: "series by flag name off"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := relaymock.NewCountedSets(t, configFlagsLocation, numberFlag)
			metrics, err := metric.NewMetrics(
				metric.MetricsOpts{
					EnableBulkMetricFlagNames:  tt.bulkNames,
					Version:                    "",
					DisableInProcessEvaluation: false,
				},
			)
			require.NoError(t, err)

			ctrl := ofrep.NewOFREPEvaluate(sets, metrics, ofrep.EventStream{})
			mux := http.NewServeMux()
			mux.Handle("POST /ofrep/v1/evaluate/flags", helper.Handle(ctrl.BulkEvaluate, false))

			body, err := os.ReadFile(testdataDir + ofrepValidRequestJSON)
			require.NoError(t, err)

			req := httptest.NewRequestWithContext(t.Context(),
				http.MethodPost, "/ofrep/v1/evaluate/flags", strings.NewReader(string(body)))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			mux.ServeHTTP(httptest.NewRecorder(), req)

			byName := seriesCounts(t, metrics, bulkFlagMetric)

			if !tt.bulkNames {
				assert.Empty(t, served().Bulk())
				assert.Empty(t, byName)

				return
			}

			assert.Equal(t, []string{numberFlag}, served().Bulk(), "the held flag is counted on its series")
			assert.NotContains(t, byName, numberFlag)
			assert.NotEmpty(t, byName, "the other flags of the answer are counted by name")

			for flag, value := range byName {
				assert.InDelta(t, 1, value, 0, "%s is counted once", flag)
			}
		})
	}
}
