package flagdef_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	userPrefix = "user-"
)

// legacyEvaluate is the evaluation before the fix: the percentages are summed in the given order (it used to be the
// map iteration order) to get the modulus, the buckets are walked in reverse sorted order, and a hash beyond the
// last bucket is an error (returned as "").
func legacyEvaluate(percentages map[string]float64, sumOrder []string, key, flagName string) string {
	sum := 0.0
	for _, n := range sumOrder {
		sum += percentages[n]
	}

	hash := evalcore.BuildHash(flagName, key, uint32(sum*flagdef.PercentageMultiplier))

	names := make([]string, 0, len(percentages))
	for n := range percentages {
		names = append(names, n)
	}

	slices.Sort(names)

	start := 0.0
	for _, name := range slices.Backward(names) {
		end := start + percentages[name]*flagdef.PercentageMultiplier
		if uint32(start) <= hash && uint32(end) > hash {
			return name
		}

		start = end
	}

	return ""
}

func permutations(names []string) [][]string {
	if len(names) <= 1 {
		return [][]string{slices.Clone(names)}
	}

	var out [][]string

	for i := range names {
		rest := slices.Concat(names[:i:i], names[i+1:])
		for _, p := range permutations(rest) {
			out = append(out, append([]string{names[i]}, p...))
		}
	}

	return out
}

// assertRolloutMatchesLegacy compares the rule with the legacy algorithm over every summation order of the
// percentages, for 3000 keys.
func assertRolloutMatchesLegacy(t *testing.T, r *flagdef.Rule, percentages map[string]float64) {
	t.Helper()

	names := make([]string, 0, len(percentages))
	for n := range percentages {
		names = append(names, n)
	}

	slices.Sort(names)
	orders := permutations(names)

	for k := range 3000 {
		key := fmt.Sprint(userPrefix, k)

		legacy := map[string]bool{}
		for _, o := range orders {
			legacy[legacyEvaluate(percentages, o, key, fixtures.FlagKeyMy)] = true
		}

		variation, err := r.EvaluatePercentageRollout(key, fixtures.FlagKeyMy)
		require.NoError(t, err, key)
		require.Positive(t, percentages[variation], "variation without share for %s", key)
		again, _ := r.EvaluatePercentageRollout(key, fixtures.FlagKeyMy)
		require.Equal(t, variation, again, "not deterministic for %s", key)

		switch {
		case len(legacy) == 1 && !legacy[""]:
			require.True(t, legacy[variation], "user %s moved to %s", key, variation)
		case len(legacy) == 1: // the legacy code failed for every order
		case legacy[""]:
			// legacy failed for some orders: the variation is one of the legacy ones or the fallback.
		default:
			require.True(t, legacy[variation], "user %s: %s is not one of %v", key, variation, legacy)
		}
	}
}

// TestRule_EvaluatePercentageRollout pins the bucketing of known keys, produced by the code before the fix of the
// modulus (a user must keep the same variation, including when the sum of the percentages is not exact). Every row
// is also compared with the legacy algorithm over every summation order of the percentages, for 3000 keys:
//   - when the legacy result is the same for every order, the result is the same (users do not move);
//   - when the legacy result depends on the order, the result is one of the legacy results, or the last variation
//     with a share when the legacy code failed for some orders;
//   - when the legacy code failed for every order, a variation with a share is served.
//
// A hash beyond the end of the last bucket (the modulus is one above it because of float rounding) takes the last
// variation that has a share, never one without: the rows "beyond the last bucket" use keys that have that hash.
func TestRule_EvaluatePercentageRollout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		percentages map[string]float64
		name        string
		// keys defaults to user-1 to user-8
		keys []string
		want []string
	}{
		{
			name:        "0.2/0.7",
			percentages: map[string]float64{"A": 0.2, "B": 0.7},
			want:        []string{"B", "B", "B", "B", "B", "A", "B", "A"},
		},
		{
			name:        "0.1/0.2",
			percentages: map[string]float64{"A": 0.1, "B": 0.2},
			want:        []string{"B", "B", "B", "B", "A", "B", "A", "A"},
		},
		{
			name:        "0.1/0.2/0.7",
			percentages: map[string]float64{"A": 0.1, "B": 0.2, "C": 0.7},
			want:        []string{"C", "C", "B", "C", "A", "C", "C", "B"},
		},
		{
			name:        "0.1/0.2/0.3",
			percentages: map[string]float64{"A": 0.1, "B": 0.2, "C": 0.3},
			want:        []string{"C", "C", "B", "B", "C", "C", "A", "A"},
		},
		{
			name:        "33.3/33.3/33.3",
			percentages: map[string]float64{"A": 33.3, "B": 33.3, "C": 33.3},
			want:        []string{"A", "A", "A", "A", "A", "C", "C", "C"},
		},
		{
			name:        "33.3/33.3/33.4",
			percentages: map[string]float64{"A": 33.3, "B": 33.3, "C": 33.4},
			want:        []string{"B", "C", "A", "B", "C", "A", "A", "B"},
		},
		{
			name:        "12.5/12.5/25/50",
			percentages: map[string]float64{"A": 12.5, "B": 12.5, "C": 25, "D": 50},
			want:        []string{"D", "D", "B", "D", "D", "A", "C", "D"},
		},
		{
			name:        "0.1/0.2/0.3/0.4",
			percentages: map[string]float64{"A": 0.1, "B": 0.2, "C": 0.3, "D": 0.4},
			want:        []string{"C", "D", "B", "C", "A", "C", "D", "B"},
		},
		{
			name:        "50/50",
			percentages: map[string]float64{"A": 50, "B": 50},
			want:        []string{"B", "B", "A", "B", "B", "A", "A", "B"},
		},
		{
			name:        "10/80/10",
			percentages: map[string]float64{"A": 10, "B": 80, "C": 10},
			want:        []string{"B", "C", "B", "B", "B", "A", "B", "B"},
		},
		{
			name:        "1/99",
			percentages: map[string]float64{"A": 1, "B": 99},
			want:        []string{"B", "B", "B", "B", "B", "B", "B", "B"},
		},
		{
			name:        "60/40",
			percentages: map[string]float64{"A": 60, "B": 40},
			want:        []string{"B", "B", "A", "A", "B", "A", "A", "B"},
		},
		{
			name:        "0.16666666666666666/0.5833333333333333/1.5",
			percentages: map[string]float64{"A": 0.16666666666666666, "B": 0.5833333333333333, "C": 1.5},
			want:        []string{"C", "C", "C", "A", "C", "B", "A", "B"},
		},
		{
			name:        "0.001/0.002/0.003",
			percentages: map[string]float64{"A": 0.001, "B": 0.002, "C": 0.003},
			want:        []string{"A", "C", "C", "B", "B", "C", "A", "C"},
		},
		{
			name:        "150/75",
			percentages: map[string]float64{"A": 150, "B": 75},
			want:        []string{"A", "A", "B", "A", "B", "A", "A", "B"},
		},
		{
			name:        "0.7/0.1/0.1/0.1",
			percentages: map[string]float64{"A": 0.7, "B": 0.1, "C": 0.1, "D": 0.1},
			want:        []string{"A", "A", "B", "A", "D", "C", "A", "A"},
		},
		{
			name:        "16.7/16.7/16.6/16.7/16.6/16.7",
			percentages: map[string]float64{"A": 16.7, "B": 16.7, "C": 16.6, "D": 16.7, "E": 16.6, "F": 16.7},
			want:        []string{"D", "F", "B", "D", "E", "A", "B", "D"},
		},
		{
			name:        "0.1/0.1/0.1/0.1/0.1/0.1",
			percentages: map[string]float64{"A": 0.1, "B": 0.1, "C": 0.1, "D": 0.1, "E": 0.1, "F": 0.1},
			want:        []string{"E", "F", "B", "B", "D", "E", "A", "A"},
		},
		{
			name:        "0.3/0.6/0.1",
			percentages: map[string]float64{"A": 0.3, "B": 0.6, "C": 0.1},
			want:        []string{"B", "B", "B", "B", "C", "B", "A", "A"},
		},
		{
			name:        "0/0.3/0.7",
			percentages: map[string]float64{"A": 0, "B": 0.3, "C": 0.7},
			want:        []string{"C", "C", "C", "C", "C", "C", "B", "B"},
		},
		{
			name:        "0.7/0.2/0",
			percentages: map[string]float64{"A": 0.7, "B": 0.2, "C": 0},
			want:        []string{"A", "B", "A", "B", "A", "A", "A", "A"},
		},
		{
			name:        "0.0001/0.0002",
			percentages: map[string]float64{"A": 0.0001, "B": 0.0002},
			want:        []string{"A", "A", "A", "A", "A", "A", "A", "A"},
		},
		{
			name:        "beyond the last bucket takes the last variation with a share",
			percentages: map[string]float64{"A": 0.749, "B": 1.017, "C": 2.03},
			keys:        []string{"key-3194"},
			want:        []string{"A"},
		},
		{
			name:        "beyond the last bucket skips a variation without a share",
			percentages: map[string]float64{"A": 0, "B": 2.026, "C": 2.038},
			keys:        []string{"key-2500"},
			want:        []string{"B"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			keys := tt.keys
			if keys == nil {
				keys = []string{
					fixtures.UserKeyOne,
					userTwo,
					userThree,
					"user-4",
					"user-5",
					"user-6",
					"user-7",
					"user-8",
				}
			}

			r := flagdef.Rule{Percentages: &tt.percentages}
			got := make([]string, 0, len(keys))

			for _, key := range keys {
				variation, err := r.EvaluatePercentageRollout(key, fixtures.FlagKeyMy)
				require.NoError(t, err, key)

				got = append(got, variation)
			}

			assert.Equal(t, tt.want, got)

			assertRolloutMatchesLegacy(t, &r, tt.percentages)
		})
	}
}
