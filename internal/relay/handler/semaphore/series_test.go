package semaphore_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// A flag set that has a series for a flag takes the count of an evaluation: the metric is not counted by name for it,
// and is for a flag the flag set holds no series for.
func Test_flag_eval_Handler_CountsOnTheSeriesOfTheFlagSet(t *testing.T) {
	t.Parallel()

	const metricName = "semaphore_flag_evaluations_total"

	tests := []struct {
		name         string
		wantByName   string
		flagKeys     []string
		wantOnSeries []string
	}{
		{
			name: "a held flag", flagKeys: []string{flagOnlyForAdmin, flagOnlyForAdmin},
			wantOnSeries: []string{flagOnlyForAdmin, flagOnlyForAdmin},
		},
		{
			name: "a flag that is not held is counted by name", flagKeys: []string{flagOnlyForAdmin, testFlagRuleApply},
			wantOnSeries: []string{flagOnlyForAdmin},
			wantByName: "# HELP " + metricName + " Counter events for number of flag evaluation.\n" +
				"# TYPE " + metricName + " counter\n" +
				metricName + "{flag_name=\"" + testFlagRuleApply + "\"} 1\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			served, sets := relaymock.NewCountedSets(t, configFlagsLocation, flagOnlyForAdmin)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			flagEval := semaphore.NewFlagEval(sets, metrics)

			body, err := os.ReadFile(testdataDir + flagEvalValidRequest)
			require.NoError(t, err)

			for _, flagKey := range tt.flagKeys {
				req := httptest.NewRequestWithContext(t.Context(),
					http.MethodPost, "/v1/feature/"+flagKey+"/eval", strings.NewReader(string(body)))
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
				req.SetPathValue("flagKey", flagKey)
				//nolint:errcheck // error ignored; test checks side effects or faults
				_ = flagEval.Handler(httptest.NewRecorder(), req)
			}

			assert.Equal(t, tt.wantOnSeries, served().Evaluations())
			assert.NoError(t, testutil.GatherAndCompare(metrics.Registry, strings.NewReader(tt.wantByName), metricName))
		})
	}
}

// The bulk metric counts each flag of the answer on the series of the flag set when it has a series by flag name, and
// by name for the flags without one; with the series off it counts the call only.
func Test_all_flag_Handler_CountsOnTheSeriesOfTheFlagSet(t *testing.T) {
	t.Parallel()

	const byFlag = "semaphore_all_flags_evaluations_with_flag_total"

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

			served, sets := relaymock.NewCountedSets(t, configFlagsLocation, flagOnlyForAdmin)

			metrics, err := metric.NewMetrics(
				metric.MetricsOpts{
					EnableBulkMetricFlagNames:  tt.bulkNames,
					Version:                    "",
					DisableInProcessEvaluation: false,
				},
			)
			require.NoError(t, err)

			ctrl := semaphore.NewAllFlags(sets, metrics)

			body, err := os.ReadFile(testdataDir + "/all_flags/valid_request.json")
			require.NoError(t, err)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/allflags",
				strings.NewReader(string(body)))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			require.NoError(t, ctrl.Handler(httptest.NewRecorder(), req))

			families, err := metrics.Registry.Gather()
			require.NoError(t, err)

			byName := map[string]float64{}

			for _, family := range families {
				if family.GetName() != byFlag {
					continue
				}

				for _, sample := range family.GetMetric() {
					byName[sample.GetLabel()[0].GetValue()] = sample.GetCounter().GetValue()
				}
			}

			if !tt.bulkNames {
				assert.Empty(t, served().Bulk())
				assert.Empty(t, byName)

				return
			}

			assert.Equal(t, []string{flagOnlyForAdmin}, served().Bulk(), "the held flag is counted on its series")
			assert.NotContains(t, byName, flagOnlyForAdmin)
			assert.NotEmpty(t, byName, "the other flags of the answer are counted by name")

			for flag, value := range byName {
				assert.InDelta(t, 1, value, 0, "%s is counted once", flag)
			}
		})
	}
}
