package flagdef

import (
	"runtime"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	changedName = "changed"
	theme       = "theme"
)

// runParallel runs fn from 8 goroutines, to be used with -race.
func runParallel(n int, fn func(i int)) {
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range n {
				fn(i)
			}
		})
	}

	wg.Wait()
}

func scheduledFlag(base time.Time) *InternalFlag {
	flg := &InternalFlag{
		Variations: &map[string]*any{
			"A": new(any("a")),
			"B": new(any("b")),
		},
		DefaultRule: &Rule{VariationResult: new("A")},
		Scheduled: &[]ScheduledStep{
			{
				Date:        new(base.Add(2 * time.Hour)),
				DefaultRule: &Rule{VariationResult: new("B")},
			},
			{
				Date:    new(base.Add(time.Hour)),
				Version: new("v2"),
			},
		},
	}

	return flg
}

func TestInternalFlag_ScheduledSteps_ResultFollowsDueSteps(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()

	tests := []struct {
		name        string
		wantVar     string
		wantVersion string
		offset      time.Duration
	}{
		{name: "no step due", offset: 0, wantVar: "A", wantVersion: ""},
		{name: "one step due (steps are not in date order)", offset: 90 * time.Minute, wantVar: "A", wantVersion: "v2"},
		{name: "both steps due", offset: 3 * time.Hour, wantVar: "B", wantVersion: "v2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := NewService()
			flg := scheduledFlag(base)
			before := *flg.Scheduled

			runParallel(200, func(int) {
				ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).Build()
				ctx.AddCustomAttribute(fixtures.GoFeatureFlagOrg, map[string]any{
					fixtures.CurrentDateTime: base.Add(tt.offset).Format(time.RFC3339Nano),
				})
				v, d := flg.Value(fixtures.FlagKeyBare, ctx, Context{Service: svc})
				assert.Equal(t, tt.wantVar == "A", v == "a")
				assert.Equal(t, tt.wantVar, d.Variant)
			})

			res, err := flg.applyScheduledRolloutSteps(svc, base.Add(tt.offset))
			require.NoError(t, err)
			assert.Equal(t, tt.wantVersion, res.GetVersion())
			// the flag itself is never modified
			assert.Empty(t, flg.GetVersion())
			assert.Equal(t, "A", flg.GetDefaultRule().GetVariationResult())
			assert.Equal(t, before, *flg.Scheduled)
		})
	}
}

// the memoized flags must not outlive the flag they were built for.
func TestScheduledMemo_ReleasesEntriesOfCollectedFlags(t *testing.T) {
	t.Parallel()

	svc := NewService()
	f := scheduledFlag(clocktest.Instant())
	key := weak.Make(f.Scheduled)
	_, err := f.applyScheduledRolloutSteps(svc, clocktest.Instant())
	require.NoError(t, err)

	_, ok := svc.scheduled.entries.Load(key)
	require.True(t, ok)
	// f is not used past this point, so the flag (and its Scheduled) is unreachable and collectable.
	assert.Eventually(t, func() bool {
		runtime.GC()

		_, stillThere := svc.scheduled.entries.Load(key)

		return !stillThere
	}, 5*time.Second, 20*time.Millisecond)
}

// the value handed to the caller belongs to the evaluation: changing it must not change the
// result of the next evaluations (the flag is memoized and shared).
func TestInternalFlag_ScheduledSteps_ReturnedValueIsNotShared(t *testing.T) {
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
			flg := &InternalFlag{
				Variations:  &map[string]*any{"A": &val},
				DefaultRule: &Rule{VariationResult: new("A")},
				Scheduled: &[]ScheduledStep{{
					Date:    new(base.Add(-time.Hour)),
					Version: new("v2"),
				}},
			}
			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).Build()
			first, _ := flg.Value(fixtures.FlagKeyBare, ctx, Context{Service: NewService()})
			tt.mutate(t, first)

			second, _ := flg.Value(fixtures.FlagKeyBare, ctx, Context{Service: NewService()})
			assert.Equal(t, tt.wantSecond(), second)
		})
	}
}
