package usagefold_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
)

// A part of a set is the set that Fold makes of the records of the keys of that part alone.
func TestSet_Partition(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	opts := usagefold.Options{
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: time.Hour,
		Now: func() time.Time { return base },
	}

	events := []exporter.ExportableEvent{
		record("s", "a1", 2, base),
		record("s", "a2", 3, base.Add(90*time.Minute)),
		record("s", "b1", 1, base.Add(2*time.Hour)),
		record("s", "b1", 4, base.Add(30*time.Hour)),
		record("s", "c1", 5, base.Add(-48*time.Hour)),
		record("s", "zero", 0, base),
		record("s", "a2", 7, base.Add(-time.Hour)),
	}

	byGroup := func(key string) int {
		switch {
		case strings.HasPrefix(key, "a"):
			return 0
		case strings.HasPrefix(key, "b"):
			return 1
		case strings.HasPrefix(key, "c"):
			return 2
		default:
			return -1
		}
	}

	tests := []struct {
		name       string
		wantPrefix []string // the prefix of the keys of each part
		parts      int
	}{
		{name: "three parts", parts: 3, wantPrefix: []string{"a", "b", "c"}},
		{name: "a key of a part that does not exist is dropped", parts: 2, wantPrefix: []string{"a", "b"}},
		{name: "no parts", parts: 0, wantPrefix: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			batch, err := usagefold.Fold(events, opts)
			require.NoError(t, err)

			got := batch.Sets["s"].Partition(tt.parts, byGroup)
			require.Len(t, got, len(tt.wantPrefix))

			for i, prefix := range tt.wantPrefix {
				var own []exporter.ExportableEvent

				for _, event := range events {
					//nolint:errcheck // optional type assertion in test fake or helper
					if rec, _ := event.(*exporter.UsageEvent); strings.HasPrefix(rec.Key, prefix) {
						own = append(own, event)
					}
				}

				want, foldErr := usagefold.Fold(own, opts)
				require.NoError(t, foldErr)

				assert.Equal(t, want.Sets["s"], got[i], prefix)
			}
		})
	}

	t.Run("a nil set has no parts and a part with no flag is nil", func(t *testing.T) {
		t.Parallel()

		var none *usagefold.Set

		assert.Nil(t, none.Partition(2, byGroup))

		batch, err := usagefold.Fold(events[:1], opts)
		require.NoError(t, err)

		got := batch.Sets["s"].Partition(2, byGroup)
		require.Len(t, got, 2)
		assert.NotNil(t, got[0])
		assert.Nil(t, got[1])
	})
}
