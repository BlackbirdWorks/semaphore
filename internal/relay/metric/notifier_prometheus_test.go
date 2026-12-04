package metric_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	testFlagAddOne   = "test-flagAdd1"
	testFlagAddTwo   = "test-flagAdd2"
	testFlagAddThree = "test-flagAdd3"
)

func TestNotifierPrometheus_Notify(t *testing.T) {
	t.Parallel()

	const (
		changes = "semaphore_flag_changes_total"
		created = "semaphore_flag_create_total"
		updated = "semaphore_flag_update_total"
		deleted = "semaphore_flag_delete_total"
		byCreat = "semaphore_flag_create_by_flag_total"
		byUpdat = "semaphore_flag_update_by_flag_total"
		byDelet = "semaphore_flag_delete_by_flag_total"
	)

	tests := []struct {
		diff notifier.DiffCache
		want map[string]float64
		name string
	}{
		{
			name: "no diff",
			diff: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{},
				Updated: map[string]notifier.DiffUpdated{},
				Added:   map[string]flagdef.Flag{},
			},
			want: map[string]float64{changes: 0, created: 0, updated: 0, deleted: 0},
		},
		{
			name: "with diff",
			diff: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{fixtures.FlagKeyTest: &flagdef.InternalFlag{}},
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyTestSecond: {Before: &flagdef.InternalFlag{}, After: &flagdef.InternalFlag{}},
				},
				Added: map[string]flagdef.Flag{
					testFlagAddOne:   &flagdef.InternalFlag{},
					testFlagAddTwo:   &flagdef.InternalFlag{},
					testFlagAddThree: &flagdef.InternalFlag{},
				},
			},
			want: map[string]float64{
				changes: 1, created: 3, updated: 1, deleted: 1,
				flagSeries(byCreat, testFlagAddOne):             1,
				flagSeries(byCreat, testFlagAddTwo):             1,
				flagSeries(byCreat, testFlagAddThree):           1,
				flagSeries(byUpdat, fixtures.FlagKeyTestSecond): 1,
				flagSeries(byDelet, fixtures.FlagKeyTest):       1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			m, err := metric.NewMetrics()
			require.NoError(t, err)

			require.NoError(t, metric.NewPrometheusNotifier(m).Notify(t.Context(), tt.diff))

			assert.Equal(t, tt.want, series(t, m, changes, created, updated, deleted, byCreat, byUpdat, byDelet))
		})
	}
}
