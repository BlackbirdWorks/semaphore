package flagdef_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// progressiveHashRange is the number of buckets of a progressive rollout: 100% is 100 * PercentageMultiplier.
const progressiveHashRange = uint32(100 * flagdef.PercentageMultiplier)

// keyWithHash returns a bucketing key that the rollout of the flag puts in the bucket hash.
func keyWithHash(tb testing.TB, flagName string, hash uint32) string {
	tb.Helper()

	for i := range 50_000_000 {
		key := "key-" + strconv.Itoa(i)
		if evalcore.BuildHash(flagName, key, progressiveHashRange) == hash {
			return key
		}
	}

	require.FailNow(tb, "no key found", "hash %d", hash)

	return ""
}

func TestRule_EvaluateProgressiveRollout(t *testing.T) {
	t.Parallel()

	const flagName = "progressive-flag"

	now := clocktest.Instant()
	rule := &flagdef.Rule{
		ProgressiveRollout: &flagdef.ProgressiveRollout{
			Initial: &flagdef.ProgressiveRolloutStep{
				Variation:  new("A"),
				Percentage: new(float64(0)),
				Date:       new(now.Add(-1 * time.Second)),
			},
			End: &flagdef.ProgressiveRolloutStep{
				Variation:  new("B"),
				Percentage: new(float64(25)),
				Date:       new(now.Add(1 * time.Second)),
			},
		},
	}

	tests := []struct {
		date time.Time
		name string
		want string
		hash uint32
	}{
		{name: "before the initial date a low hash is A", date: now.Add(-2 * time.Second), hash: 1, want: "A"},
		{name: "before the initial date a high hash is A", date: now.Add(-2 * time.Second), hash: 99999, want: "A"},
		{name: "half way, below the share of B", date: now, hash: 5, want: "B"},
		{name: "half way, last hash of B", date: now, hash: 12499, want: "B"},
		{name: "half way, first hash of A", date: now, hash: 12500, want: "A"},
		{name: "at the end date, last hash of B", date: now.Add(1 * time.Second), hash: 24999, want: "B"},
		{name: "at the end date, first hash of A", date: now.Add(1 * time.Second), hash: 25000, want: "A"},
		{name: "after the end date, last hash of B", date: now.Add(5 * time.Second), hash: 24999, want: "B"},
		{name: "after the end date, first hash of A", date: now.Add(5 * time.Second), hash: 25000, want: "A"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := rule.EvaluateProgressiveRollout(keyWithHash(t, flagName, tt.hash), flagName, tt.date)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
