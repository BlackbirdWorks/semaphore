package flagdef_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	theme     = "theme"
	stageRule = "r"
)

func scheduledFlag(base time.Time) *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"A": new(any("a")),
			"B": new(any("b")),
		},
		DefaultRule: &flagdef.Rule{VariationResult: new("A")},
		Scheduled: &[]flagdef.ScheduledStep{
			{
				Date:        flagspec.UTCPtr(base.Add(2 * time.Hour)),
				DefaultRule: &flagdef.Rule{VariationResult: new("B")},
			},
			{
				Date:       flagspec.UTCPtr(base.Add(time.Hour)),
				Variations: &map[string]*any{"A": new(any("a2"))},
			},
		},
	}
}

func TestInternalFlag_Value_ScheduledStepsDueAtADate(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()

	tests := []struct {
		name        string
		wantValue   any
		wantVariant string
		offset      time.Duration
	}{
		{name: "no step due", offset: 0, wantValue: "a", wantVariant: "A"},
		{
			name:        "one step due, steps are not in date order",
			offset:      90 * time.Minute,
			wantValue:   "a2",
			wantVariant: "A",
		},
		{name: "both steps due", offset: 3 * time.Hour, wantValue: "b", wantVariant: "B"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := scheduledFlag(base)

			runParallel(200, func(int) {
				ctx := atDate(ffcontext.NewEvaluationContext(fixtures.ContextKindUser), base.Add(tt.offset))
				value, details := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
				assert.Equal(t, tt.wantValue, value)
				assert.Equal(t, tt.wantVariant, details.Variant)
			})

			assert.Equal(t, scheduledFlag(base), flg, "the flag itself is never modified")
		})
	}
}

// stagedFlag: the step 1 adds the rule "r", the steps 2 and 3 change it.
func stagedFlag(base time.Time, rule func(stage int) flagdef.Rule) *flagdef.InternalFlag {
	steps := make([]flagdef.ScheduledStep, 0, 3)

	for stage := 1; stage <= 3; stage++ {
		staged := rule(stage)
		staged.Name = new(stageRule)
		steps = append(steps, flagdef.ScheduledStep{
			Date:  flagspec.UTCPtr(base.Add(time.Duration(stage) * time.Hour)),
			Rules: &[]flagdef.Rule{staged},
		})
	}

	return &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"A": new(any("a")), "B": new(any("b")),
		},
		DefaultRule: &flagdef.Rule{VariationResult: new("A")},
		Scheduled:   &steps,
	}
}

func TestInternalFlag_Value_ScheduledStagesDoNotShareRules(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()
	hashes := []uint32{1999, 2000, 19999, 20000, 39999, 40000}

	percentages := func(stage int) flagdef.Rule {
		return flagdef.Rule{
			Percentages: &[]map[string]float64{{"A": 50, "B": 50}, {"A": 100, "B": 0}, {"A": 0, "B": 100}}[stage-1],
		}
	}
	progressive := func(stage int) flagdef.Rule {
		return flagdef.Rule{ProgressiveRollout: &flagdef.ProgressiveRollout{
			Initial: &flagdef.ProgressiveRolloutStep{
				Variation: new("A"), Percentage: new(float64(0)), Date: flagspec.UTCPtr(base.Add(-2 * time.Hour)),
			},
			End: &flagdef.ProgressiveRolloutStep{
				Variation: new(
					"B",
				),
				Percentage: new([]float64{2, 20, 40}[stage-1]),
				Date:       flagspec.UTCPtr(base.Add(-time.Hour)),
			},
		}}
	}

	tests := []struct {
		rule func(stage int) flagdef.Rule
		keys func(t *testing.T) []string
		name string
		// wantByStage is the variation of each key, for the number of the stages that are due (0 to 3)
		wantByStage [][]string
	}{
		{
			name: "percentages",
			rule: percentages,
			keys: func(*testing.T) []string {
				return []string{
					fixtures.UserKeyOne,
					userTwo,
					userThree,
					"user-4",
					"user-5",
					"user-6",
					"user-7",
					"user-8",
				}
			},
			wantByStage: [][]string{
				{"A", "A", "A", "A", "A", "A", "A", "A"},
				{"B", "B", "A", "B", "B", "A", "A", "B"},
				{"A", "A", "A", "A", "A", "A", "A", "A"},
				{"B", "B", "B", "B", "B", "B", "B", "B"},
			},
		},
		{
			name: "progressive rollout",
			rule: progressive,
			keys: func(t *testing.T) []string {
				t.Helper()

				keys := make([]string, 0, len(hashes))
				for _, hash := range hashes {
					keys = append(keys, keyWithHash(t, fixtures.FlagKeyMy, hash))
				}

				return keys
			},
			wantByStage: [][]string{
				{"A", "A", "A", "A", "A", "A"},
				{"B", "A", "A", "A", "A", "A"},
				{"B", "B", "B", "A", "A", "A"},
				{"B", "B", "B", "B", "B", "A"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := stagedFlag(base, tt.rule)
			keys := tt.keys(t)

			// stages in an order that makes a stage change the ones that follow it, on the same loaded flag
			for _, due := range []int{2, 3, 2, 1, 3, 1, 3, 2, 0, 3} {
				got := make([]string, 0, len(keys))

				for _, key := range keys {
					ctx := atDate(
						ffcontext.NewEvaluationContext(key),
						base.Add(time.Duration(due)*time.Hour+time.Minute),
					)
					_, details := flg.Value(fixtures.FlagKeyMy, ctx, flagdef.Context{Service: svc})
					got = append(got, details.Variant)
				}

				assert.Equal(t, tt.wantByStage[due], got, "due steps: %d", due)
			}

			assert.Equal(t, stagedFlag(base, tt.rule), flg, "the steps are never modified")
		})
	}
}

// the value handed to the caller belongs to the evaluation: changing it must not change the
// result of the next evaluations (the flag is memoized and shared).
func TestInternalFlag_Value_ScheduledValueIsNotShared(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate func(t *testing.T, v any)
		value  func() any
		// wantSecond is the value the second evaluation returns: the mutation of the first one is not shared
		wantSecond func() any
		name       string
	}{
		{
			name:       "object",
			value:      func() any { return map[string]any{theme: "light", fixtures.NestedKey: map[string]any{"a": "b"}} },
			wantSecond: func() any { return map[string]any{theme: "light", fixtures.NestedKey: map[string]any{"a": "b"}} },
			mutate: func(t *testing.T, v any) {
				t.Helper()

				m, ok := v.(map[string]any)
				require.True(t, ok)

				m[theme] = "dark"
				nested, ok := m[fixtures.NestedKey].(map[string]any)
				require.True(t, ok)

				nested["a"] = changedName
			},
		},
		{
			name:       "array",
			value:      func() any { return []any{"a", map[string]any{"k": "v"}, []any{"x"}} },
			wantSecond: func() any { return []any{"a", map[string]any{"k": "v"}, []any{"x"}} },
			mutate: func(t *testing.T, v any) {
				t.Helper()

				arr, ok := v.([]any)
				require.True(t, ok)

				arr[0] = changedName
				elem1, ok := arr[1].(map[string]any)
				require.True(t, ok)

				elem1["k"] = changedName
				elem2, ok := arr[2].([]any)
				require.True(t, ok)

				elem2[0] = changedName
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := clocktest.Instant()
			val := tt.value()
			flg := &flagdef.InternalFlag{
				Variations:  &map[string]*any{"A": &val},
				DefaultRule: &flagdef.Rule{VariationResult: new("A")},
				Scheduled: &[]flagdef.ScheduledStep{{
					Date:    flagspec.UTCPtr(base.Add(-time.Hour)),
					Version: new("v2"),
				}},
			}
			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).Build()
			svc := flagdef.NewService()
			first, _ := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
			tt.mutate(t, first)

			second, _ := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
			assert.Equal(t, tt.wantSecond(), second)
		})
	}
}
