package flagdef_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	changedName = "changed"
)

const (
	ownedUserKey     = "user"
	ownedRaceWorkers = 8
	ownedRaceRounds  = 200
)

func TestInternalFlag_DeepCopy(t *testing.T) {
	t.Parallel()

	ptr := func(v any) *any { return &v }

	tests := []struct {
		value func() any
		// mutate changes the copied value in place.
		mutate func(t *testing.T, v any)
		name   string
		// wantOriginalUnchanged is whether the original equals what it was built as after the copy was mutated
		wantOriginalUnchanged bool
	}{
		{name: "nil", wantOriginalUnchanged: true, value: func() any { return nil }, mutate: func(*testing.T, any) {}},
		{
			name:                  "scalar",
			wantOriginalUnchanged: true,
			value:                 func() any { return "a" },
			mutate:                func(*testing.T, any) {},
		},
		{
			name:                  "map of any",
			wantOriginalUnchanged: true,
			value:                 func() any { return map[string]any{"a": []any{1}} },
			mutate: func(t *testing.T, v any) {
				t.Helper()

				m, ok := v.(map[string]any)
				require.True(t, ok)
				s, ok := m["a"].([]any)
				require.True(t, ok)

				s[0] = 2
			},
		},
		{
			name:                  "typed slice",
			wantOriginalUnchanged: true,
			value:                 func() any { return []string{"a"} },
			mutate: func(t *testing.T, v any) {
				t.Helper()

				s, ok := v.([]string)
				require.True(t, ok)

				s[0] = "b"
			},
		},
		{
			name:                  "typed map",
			wantOriginalUnchanged: true,
			value:                 func() any { return map[string]string{"a": "a"} },
			mutate: func(t *testing.T, v any) {
				t.Helper()

				m, ok := v.(map[string]string)
				require.True(t, ok)

				m["a"] = "b"
			},
		},
		{
			name:                  "typed map of slices",
			wantOriginalUnchanged: true,
			value:                 func() any { return map[string][]int{"a": {1}} },
			mutate: func(t *testing.T, v any) {
				t.Helper()

				m, ok := v.(map[string][]int)
				require.True(t, ok)

				m["a"][0] = 2
			},
		},
		{
			name:                  "nil map and slice",
			wantOriginalUnchanged: true,
			value:                 func() any { return map[string]any{"m": map[string]string(nil), "s": []int(nil), "n": nil} },
			mutate:                func(*testing.T, any) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			build := func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations: &map[string]*any{"A": ptr(tt.value()), "nil": nil},
					Metadata:   &map[string]any{"m": tt.value()},
				}
			}
			orig := build()
			cp := orig.DeepCopy()
			assert.Equal(t, orig, cp)
			tt.mutate(t, *(*cp.Variations)["A"])
			tt.mutate(t, (*cp.Metadata)["m"])
			assert.Equal(
				t,
				tt.wantOriginalUnchanged,
				assert.ObjectsAreEqual(build(), orig),
				"changing the copy must not change the original",
			)
		})
	}

	var nilFlag *flagdef.InternalFlag
	assert.Nil(t, nilFlag.DeepCopy())
}

func TestInternalFlag_DeepCopyFullFlag(t *testing.T) {
	t.Parallel()

	str := func(s string) *string { return &s }
	flt := func(f float64) *float64 { return &f }
	boolean := func(b bool) *bool { return &b }
	date := time.Date(2021, 1, 2, 3, 4, 5, 0, time.UTC)
	build := func() *flagdef.InternalFlag {
		step := &flagdef.ProgressiveRolloutStep{Variation: str("A"), Percentage: flt(1), Date: flagspec.UTCPtr(date)}
		dateVal := date

		return &flagdef.InternalFlag{
			BucketingKey: str("k"),
			TrackEvents:  boolean(true),
			Disable:      boolean(false),
			Version:      str("1"),
			Rules: &[]flagdef.Rule{{
				Name: str("r"), Query: str("q"), VariationResult: str("A"), Disable: boolean(false),
				Percentages:        &map[string]float64{"A": 1},
				ProgressiveRollout: &flagdef.ProgressiveRollout{Initial: step, End: step},
			}},
			DefaultRule: &flagdef.Rule{Percentages: &map[string]float64{"A": 1}},
			Experimentation: &flagdef.ExperimentationRollout{
				Start: flagspec.UTCPtr(dateVal),
				End:   flagspec.UTCPtr(dateVal),
			},
			Scheduled: &[]flagdef.ScheduledStep{{
				Version: str("2"), Metadata: &map[string]any{"a": []any{"b"}},
				Date: flagspec.UTCPtr(dateVal),
			}},
		}
	}
	orig := build()
	copied := orig.DeepCopy()
	assert.Equal(t, orig, copied)

	(*copied.Rules)[0].ProgressiveRollout.End.Percentage = flt(9)
	*(*copied.Rules)[0].ProgressiveRollout.Initial.Variation = changedName
	*(*copied.Rules)[0].Name = changedName
	(*(*copied.Rules)[0].Percentages)["A"] = 9
	*copied.DefaultRule.Percentages = map[string]float64{}
	*copied.Experimentation.Start = flagspec.UTCOf(time.Time{})
	*(*copied.Scheduled)[0].Date = flagspec.UTCOf(time.Time{})
	aVal, ok := (*(*copied.Scheduled)[0].Metadata)["a"].([]any)
	require.True(t, ok)

	aVal[0] = changedName
	*copied.Version = changedName

	assert.Equal(t, build(), orig)
}

// asMap and asSlice read a fixture container without failing the goroutine of the caller.
func asMap(t *testing.T, v any) map[string]any {
	t.Helper()

	m, ok := v.(map[string]any)
	assert.True(t, ok)

	return m
}

func asSlice(t *testing.T, v any) []any {
	t.Helper()

	s, ok := v.([]any)
	assert.True(t, ok)

	return s
}

func TestCloneValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value  any
		want   any
		change func(t *testing.T, clone any)
		name   string
	}{
		{name: "null", value: nil, want: nil},
		{name: "string", value: "a", want: "a"},
		{name: "number", value: 1.5, want: 1.5},
		{
			name:  "object",
			value: map[string]any{"a": map[string]any{"b": []any{"c"}}},
			change: func(t *testing.T, c any) {
				t.Helper()

				asSlice(t, asMap(t, asMap(t, c)["a"])["b"])[0] = "z"
			},
			want: map[string]any{"a": map[string]any{"b": []any{"c"}}},
		},
		{
			name:  "array",
			value: []any{map[string]any{"a": "b"}},
			change: func(t *testing.T, c any) {
				t.Helper()

				asMap(t, asSlice(t, c)[0])["a"] = "z"
			},
			want: []any{map[string]any{"a": "b"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clone := flagdef.CloneValue(tt.value)
			assert.Equal(t, tt.want, clone)

			if tt.change != nil {
				tt.change(t, clone)
				assert.Equal(t, tt.want, tt.value, "the original was changed through the clone")
			}
		})
	}
}

func TestCloneMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		metadata map[string]any
		want     map[string]any
		name     string
	}{
		{name: "null", metadata: nil, want: nil},
		{name: "empty", metadata: map[string]any{}, want: map[string]any{}},
		{
			name:     "nested",
			metadata: map[string]any{"a": "b", "n": map[string]any{"k": "v"}},
			want:     map[string]any{"a": "b", "n": map[string]any{"k": "v"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clone := flagdef.CloneMetadata(tt.metadata)
			assert.Equal(t, tt.want, clone)

			if clone != nil {
				clone["added"] = true

				if nested, ok := clone["n"].(map[string]any); ok {
					nested["k"] = "changed"
				}

				assert.NotContains(t, tt.metadata, "added")
				assert.Equal(t, tt.want, tt.metadata, "the original was changed through the clone")
			}
		})
	}
}

func ownedMetadata() map[string]any {
	return map[string]any{
		ownerKey: "team-a",
		"links":  map[string]any{"docs": "https://example.com/docs"},
	}
}

// the metadata an evaluation returns belongs to the caller: whatever the path of the evaluation, the caller
// can add, change and delete keys without changing the flag, and without racing with the other evaluations.
func TestInternalFlag_Value_MetadataBelongsToTheCaller(t *testing.T) {
	t.Parallel()

	variations := func() *map[string]*any {
		return &map[string]*any{"on": new(any("on")), variantOff: new(any(variantOff))}
	}

	tests := []struct {
		flag func() *flagdef.InternalFlag
		// userKey is the targeting key of the evaluation, empty makes the bucketing fail.
		userKey      string
		name         string
		wantReason   flagdef.ResolutionReason
		wantRuleName string
		// wantNestedOwned: the nested maps of the metadata are copies (true) or shared and read-only (false).
		wantNestedOwned bool
	}{
		{
			name:    "disabled flag",
			userKey: ownedUserKey,
			flag: func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations:  variations(),
					DefaultRule: &flagdef.Rule{VariationResult: new("on")},
					Disable:     new(true),
					Metadata:    new(ownedMetadata()),
				}
			},
			wantReason:      flagdef.ReasonDisabled,
			wantNestedOwned: true,
		},
		{
			name:    "bucketing key missing",
			userKey: "",
			flag: func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations: variations(),
					DefaultRule: &flagdef.Rule{
						Percentages: &map[string]float64{"on": 50, variantOff: 50},
					},
					Metadata: new(ownedMetadata()),
				}
			},
			wantReason:      flagdef.ReasonError,
			wantNestedOwned: true,
		},
		{
			name:    "invalid targeting rule",
			userKey: ownedUserKey,
			flag: func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations: variations(),
					Rules: &[]flagdef.Rule{
						{Query: new(`key eq "` + ownedUserKey + `"`), Percentages: &map[string]float64{}},
					},
					DefaultRule: &flagdef.Rule{VariationResult: new("on")},
					Metadata:    new(ownedMetadata()),
				}
			},
			wantReason:      flagdef.ReasonError,
			wantNestedOwned: true,
		},
		{
			name:    "experiment over",
			userKey: ownedUserKey,
			flag: func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations:  variations(),
					DefaultRule: &flagdef.Rule{VariationResult: new("on")},
					Experimentation: &flagdef.ExperimentationRollout{
						End: flagspec.UTCPtr(clocktest.Instant().Add(-time.Hour)),
					},
					Metadata: new(ownedMetadata()),
				}
			},
			wantReason:      flagdef.ReasonDisabled,
			wantNestedOwned: true,
		},
		{
			name:    "memoized scheduled flag",
			userKey: ownedUserKey,
			flag: func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations:  variations(),
					DefaultRule: &flagdef.Rule{VariationResult: new("off")},
					Scheduled: &[]flagdef.ScheduledStep{
						{
							Date:        flagspec.UTCPtr(clocktest.Instant().Add(-time.Hour)),
							DefaultRule: &flagdef.Rule{VariationResult: new("on")},
						},
					},
					Metadata: new(ownedMetadata()),
				}
			},
			wantReason:      flagdef.ReasonStatic,
			wantNestedOwned: true,
		},
		{
			name:    "enabled flag",
			userKey: ownedUserKey,
			flag: func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations:  variations(),
					DefaultRule: &flagdef.Rule{VariationResult: new("on")},
					Metadata:    new(ownedMetadata()),
				}
			},
			wantReason: flagdef.ReasonStatic,
		},
		{
			name:    "enabled flag with a named rule",
			userKey: ownedUserKey,
			flag: func() *flagdef.InternalFlag {
				return &flagdef.InternalFlag{
					Variations: variations(),
					Rules: &[]flagdef.Rule{
						{Name: new("rule-1"), Query: new(`key eq "` + ownedUserKey + `"`), VariationResult: new("on")},
					},
					DefaultRule: &flagdef.Rule{VariationResult: new("off")},
					Metadata:    new(ownedMetadata()),
				}
			},
			wantReason:   flagdef.ReasonTargetingMatch,
			wantRuleName: "rule-1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flg := tt.flag()
			flagContext := flagdef.Context{Service: flagdef.NewService()}
			evalCtx := ffcontext.NewEvaluationContext(tt.userKey)

			// the content every evaluation of this flag must return.
			want := ownedMetadata()
			if tt.wantRuleName != "" {
				want["evaluatedRuleName"] = tt.wantRuleName
			}

			_, first := flg.Value("flag", evalCtx, flagContext)
			require.Equal(t, tt.wantReason, first.Reason)
			require.Equal(t, want, first.Metadata)

			// the caller changes what it received: top-level keys, and the nested containers it owns.
			first.Metadata[ownerKey] = "someone-else"
			first.Metadata["semaphore_cacheable"] = true
			delete(first.Metadata, "links")

			if tt.wantNestedOwned {
				_, nested := flg.Value("flag", evalCtx, flagContext)
				asMap(t, nested.Metadata["links"])["docs"] = "changed"
			}

			assert.Equal(t, ownedMetadata(), flg.GetMetadata(), "the metadata of the flag was changed")

			// a second evaluation (of the memoized flag for a scheduled one) is not affected by those changes.
			_, second := flg.Value("flag", evalCtx, flagContext)
			assert.Equal(t, want, second.Metadata, "the second evaluation returns what the caller changed")

			// evaluations that overlap, each changing its own result: the flag is only read.
			start := make(chan struct{})

			var wg sync.WaitGroup

			for range ownedRaceWorkers {
				wg.Go(func() {
					<-start

					for range ownedRaceRounds {
						_, res := flg.Value("flag", evalCtx, flagContext)
						res.Metadata["semaphore_cacheable"] = true
					}
				})
				wg.Go(func() {
					<-start

					for range ownedRaceRounds {
						assert.Equal(t, ownedMetadata(), flg.DeepCopy().GetMetadata())
					}
				})
			}

			close(start)
			wg.Wait()

			assert.Equal(t, ownedMetadata(), flg.GetMetadata())
		})
	}
}

// a flag without metadata and an evaluation without a named rule have no metadata: the result is nil (the caller
// creates a map before adding keys).
func TestInternalFlag_Value_NoMetadataIsNil(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flag          *flagdef.InternalFlag
		wantReason    flagdef.ResolutionReason
		wantErrorCode flagdef.ErrorCode
		name          string
	}{
		{
			name:       "enabled",
			wantReason: flagdef.ReasonStatic,
			flag: &flagdef.InternalFlag{
				Variations:  &map[string]*any{"on": new(any("on"))},
				DefaultRule: &flagdef.Rule{VariationResult: new("on")},
			},
		},
		{
			name:       "disabled",
			wantReason: flagdef.ReasonDisabled,
			flag: &flagdef.InternalFlag{
				Variations:  &map[string]*any{"on": new(any("on"))},
				DefaultRule: &flagdef.Rule{VariationResult: new("on")},
				Disable:     new(true),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, details := tt.flag.Value("flag", ffcontext.NewEvaluationContext(ownedUserKey),
				flagdef.Context{Service: flagdef.NewService()})
			assert.Equal(t, tt.wantReason, details.Reason)
			assert.Equal(t, tt.wantErrorCode, details.ErrorCode)
			assert.Nil(t, details.Metadata)
		})
	}
}
