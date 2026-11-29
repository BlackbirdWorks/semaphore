package fleet_test

import (
	"bytes"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const (
	attrPlan    = "plan"
	attrCountry = "country"
)

func newFleet(t *testing.T, seedValue uint64, size fleet.Size) *fleet.Fleet {
	t.Helper()

	f, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: size, Seed: seedValue})
	require.NoError(t, err)

	return f
}

func flagOf(t *testing.T, set *fleet.Set, shape fleet.Shape) *fleet.Flag {
	t.Helper()

	for _, flag := range set.Flags {
		if flag.Def(fleet.First).Shape == shape {
			return flag
		}
	}

	require.Failf(t, "no flag", "shape %s", shape)

	return nil
}

func TestSizeNamed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantErr  error
		wantSize fleet.Size
	}{
		{name: fleet.NameSmall, wantSize: fleet.SizeSmall()},
		{name: "full", wantSize: fleet.SizeFull()},
		{name: "huge", wantErr: fleet.ErrUnknownSize},
		{name: "", wantErr: fleet.ErrUnknownSize},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := fleet.SizeNamed(tt.name)

			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantSize, got)
		})
	}

	assert.Equal(t, 300*100, fleet.SizeFull().FlagSets*fleet.SizeFull().FlagsPerSet)
}

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		size      fleet.Size
		wantSets  int
		wantFlags int
	}{
		{name: fleet.NameSmall, size: fleet.SizeSmall(), wantSets: 6, wantFlags: 6 * 26},
		{name: "one", size: fleet.Size{FlagSets: 1, FlagsPerSet: 1, Contexts: 1}, wantSets: 1, wantFlags: 1},
		{name: "no sets", size: fleet.Size{FlagsPerSet: 1, Contexts: 1}, wantErr: fleet.ErrInvalidConfig},
		{name: "no flags", size: fleet.Size{FlagSets: 1, Contexts: 1}, wantErr: fleet.ErrInvalidConfig},
		{name: "no contexts", size: fleet.Size{FlagSets: 1, FlagsPerSet: 1}, wantErr: fleet.ErrInvalidConfig},
		{
			name:    "too many sets",
			size:    fleet.Size{FlagSets: 10000, FlagsPerSet: 1, Contexts: 1},
			wantErr: fleet.ErrInvalidConfig,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: tt.size, Seed: 1})

			require.ErrorIs(t, err, tt.wantErr)

			if tt.wantErr != nil {
				return
			}

			assert.Len(t, got.Sets, tt.wantSets)
			assert.Equal(t, tt.wantFlags, got.Flags())
			assert.Equal(t, tt.size, got.Size())
			assert.Equal(t, clock.Now().UTC(), got.Now())
		})
	}
}

func TestFleet_Objects(t *testing.T) {
	t.Parallel()

	base := newFleet(t, 7, fleet.SizeSmall())
	same := newFleet(t, 7, fleet.SizeSmall())
	other := newFleet(t, 8, fleet.SizeSmall())

	tests := []struct {
		first, second *fleet.Fleet
		name          string
		genA, genB    int
		wantEqual     bool
	}{
		{
			name:      "same seed, same bytes",
			first:     base,
			second:    same,
			genA:      fleet.First,
			genB:      fleet.First,
			wantEqual: true,
		},
		{
			name:      "same seed, reload, same bytes",
			first:     base,
			second:    same,
			genA:      fleet.Reload,
			genB:      fleet.Reload,
			wantEqual: true,
		},
		{name: "another seed", first: base, second: other, genA: fleet.First, genB: fleet.First, wantEqual: false},
		{
			name:      "the reload differs",
			first:     base,
			second:    base,
			genA:      fleet.First,
			genB:      fleet.Reload,
			wantEqual: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.first.Objects(tt.genA)
			require.NoError(t, err)

			again, err := tt.second.Objects(tt.genB)
			require.NoError(t, err)

			assert.Equal(t, tt.wantEqual, assert.ObjectsAreEqual(got, again))
		})
	}
}

func TestFleet_Objects_Documents(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())

	for _, gen := range []int{fleet.First, fleet.Reload} {
		objects, err := flt.Objects(gen)
		require.NoError(t, err)
		require.Len(t, objects, 1+len(flt.Sets))

		sets, _, err := controlplane.UnmarshalFlagSet(objects[0].Body)
		require.NoError(t, err)
		require.Len(t, sets.FlagSets, len(flt.Sets))

		for i, set := range flt.Sets {
			assert.Equal(t, set.Name, sets.FlagSets[i].Name)
			assert.Equal(t, []string{set.APIKey}, sets.FlagSets[i].APIKeys)
			assert.Equal(t, []string{fleet.FlagsObject(set.Name)}, sets.FlagSets[i].Sources)
			assert.Equal(t, fleet.FlagsObject(set.Name), objects[1+i].Name)

			flags, _, flagsErr := controlplane.UnmarshalFlags(objects[1+i].Body, controlplane.FormatYAML)
			require.NoError(t, flagsErr)
			assert.Len(t, flags, len(set.Flags))
		}
	}
}

func TestFleet_Objects_Reload(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	first, err := flt.Objects(fleet.First)
	require.NoError(t, err)

	second, err := flt.Objects(fleet.Reload)
	require.NoError(t, err)

	assert.Equal(t, first[0], second[0], "the flag sets do not change")

	changedSets := 0

	for i, set := range flt.Sets {
		differs := !bytes.Equal(first[1+i].Body, second[1+i].Body)
		assert.Equal(t, len(set.Changed()) > 0, differs, set.Name)

		if differs {
			changedSets++
		}
	}

	assert.Positive(t, changedSets)
}

func TestSet_Keys(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-a[0-9a-f]{3}-[0-9a-f]{12}$`)

	assert.Regexp(t, uuid, flt.Sets[0].APIKey, "the first key is shaped like a UUID")

	seen := map[string]bool{}

	for _, set := range flt.Sets {
		assert.False(t, seen[set.APIKey], "keys are distinct")
		assert.NotContains(t, set.APIKey, "$", "no hashed entry form")

		seen[set.APIKey] = true
	}
}

func TestFleet_Manifest(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	created := clock.Now()

	tests := []struct {
		name       string
		prefix     string
		gen        int
		wantNumber uint64
	}{
		{name: "first", gen: fleet.First, wantNumber: 1},
		{name: "reload with a prefix", gen: fleet.Reload, prefix: "tenant/", wantNumber: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := flt.Manifest(tt.gen, "stable", "control", tt.prefix, tt.wantNumber, &created)
			require.NoError(t, err)

			manifest, _, err := controlplane.UnmarshalManifest(data)
			require.NoError(t, err)
			require.NoError(t, controlplane.ValidateManifest(manifest))

			objects, err := flt.Objects(tt.gen)
			require.NoError(t, err)
			require.Len(t, manifest.Objects, len(objects))

			assert.Equal(t, tt.wantNumber, manifest.Generation)
			assert.Equal(t, "stable", manifest.Channel)

			for _, entry := range manifest.Objects {
				var body []byte

				for i := range objects {
					if objects[i].Name == entry.Name {
						body = objects[i].Body
					}
				}

				assert.Equal(t, controlplane.ChecksumOf(body), entry.Checksum, entry.Name)
				assert.Equal(t, int64(len(body)), entry.Size, entry.Name)
				assert.Equal(t, "control", entry.Connection)
				assert.Contains(t, entry.Key, tt.prefix)
			}
		})
	}
}

func TestBootstrap(t *testing.T) {
	t.Parallel()

	got := fleet.Bootstrap(`{type: file, path: "/x"}`, "manifests/stable.yaml", "stable")

	want := "version: 2\nconnections:\n  control: {type: file, path: \"/x\"}\ncontrolPlane:\n  connection: control\n" +
		"  manifest: {key: \"manifests/stable.yaml\", channel: stable, jitter: 0}\n"

	assert.Equal(t, want, got)
}

func TestFlag_Expect(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	set := flt.Sets[1]
	now := flt.Now()

	tests := []struct {
		wantVariant func(d *fleet.Def) string
		shape       fleet.Shape
		wantKind    fleet.Kind
	}{
		{
			shape:       fleet.ShapeStatic,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Default },
		},
		{shape: fleet.ShapeAll, wantKind: fleet.KindExact, wantVariant: func(d *fleet.Def) string { return d.Default }},
		{shape: fleet.ShapeSplit, wantKind: fleet.KindSplit},
		{
			shape:       fleet.ShapeRampBefore,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Ramp.Initial },
		},
		{
			shape:       fleet.ShapeRampInside,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Ramp.End },
		},
		{
			shape:       fleet.ShapeRampAfter,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Ramp.End },
		},
		{
			shape:       fleet.ShapeStepApplied,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Steps[0].Default },
		},
		{
			shape:       fleet.ShapeStepPending,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Default },
		},
		{
			shape:       fleet.ShapeWindowIn,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Default },
		},
		{shape: fleet.ShapeWindowOut, wantKind: fleet.KindInactive},
	}

	for _, tt := range tests {
		t.Run(string(tt.shape), func(t *testing.T) {
			t.Parallel()

			flag := flagOf(t, set, tt.shape)

			for i := range set.Contexts {
				ctx := &set.Contexts[i]
				got := flag.Expect(fleet.First, ctx, now)

				require.Equal(t, tt.wantKind, got.Kind)

				if tt.wantVariant != nil {
					assert.Equal(t, tt.wantVariant(flag.Def(fleet.First)), got.Variant)
				}
			}
		})
	}
}

func TestFlag_Expect_Rules(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	now := flt.Now()

	for _, set := range flt.Sets {
		rule := flagOf(t, set, fleet.ShapeRule).Def(fleet.First)
		order := flagOf(t, set, fleet.ShapeRuleOrder).Def(fleet.First)
		ruleSplit := flagOf(t, set, fleet.ShapeRuleSplit)

		matched, unmatched := 0, 0

		for i := range set.Contexts {
			ctx := &set.Contexts[i]

			// the rule names a plan: a context of that plan gets its variation, the others the default
			wantRule := rule.Default
			if ctx.Plan == rule.Rules[0].Preds[0].Values[0] {
				wantRule = rule.Rules[0].Variation
				matched++
			} else {
				unmatched++
			}

			assert.Equal(t, wantRule, flagOf(t, set, fleet.ShapeRule).Expect(fleet.First, ctx, now).Variant)

			// two rules: the first match wins, then the second, then the default
			wantOrder := order.Default

			switch {
			case ctx.Plan == order.Rules[0].Preds[0].Values[0]:
				wantOrder = order.Rules[0].Variation
			case ctx.Country == order.Rules[1].Preds[0].Values[0]:
				wantOrder = order.Rules[1].Variation
			}

			assert.Equal(t, wantOrder, flagOf(t, set, fleet.ShapeRuleOrder).Expect(fleet.First, ctx, now).Variant)

			wantKind := fleet.KindExact
			if ctx.Plan == ruleSplit.Def(fleet.First).Rules[0].Preds[0].Values[0] {
				wantKind = fleet.KindSplit
			}

			assert.Equal(t, wantKind, ruleSplit.Expect(fleet.First, ctx, now).Kind)
		}

		assert.Positive(t, matched, "a context matches the rule of %s", set.Name)
		assert.Positive(t, unmatched, "a context does not match the rule of %s", set.Name)
	}
}

func TestRule_Query(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
		rule fleet.Rule
	}{
		{
			name: "one value",
			rule: fleet.Rule{Preds: []fleet.Pred{{Attr: attrPlan, Values: []string{"pro"}}}},
			want: `plan eq "pro"`,
		},
		{
			name: "list and conjunction",
			rule: fleet.Rule{Preds: []fleet.Pred{
				{Attr: attrPlan, Values: []string{"pro", "free"}}, {Attr: attrCountry, Values: []string{"FR"}},
			}},
			want: `plan in ["pro", "free"] and country eq "FR"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.rule.Query())
		})
	}
}

func TestFlag_Changes(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	now := flt.Now()

	changed := 0

	for _, set := range flt.Sets {
		for _, flag := range set.Flags {
			differs := false

			for i := range set.Contexts {
				ctx := &set.Contexts[i]
				first, reload := flag.Expect(fleet.First, ctx, now), flag.Expect(fleet.Reload, ctx, now)
				differs = differs || first.Variant != reload.Variant
			}

			// a flag that the reload changes shows it for some context, and one that it does not change never does
			if flag.Changes() {
				changed++

				assert.True(t, differs, "%s changes but gives the same result", flag.Key)
			} else {
				assert.False(t, differs, "%s does not change but gives another result", flag.Key)
			}
		}
	}

	assert.Positive(t, changed)
}

func TestTally(t *testing.T) {
	t.Parallel()

	half := fleet.Expectation{Kind: fleet.KindSplit, Weights: map[string]float64{"a": 50, "b": 50}}

	tests := []struct {
		name     string
		hits     int
		samples  int
		want     bool
		wantSeen int
	}{
		{name: "balanced", samples: 400, hits: 200, want: true, wantSeen: 400},
		{name: "within the tolerance", samples: 400, hits: 200 + 59, want: true, wantSeen: 400},
		{name: "beyond the tolerance", samples: 400, hits: 200 + 61, want: false, wantSeen: 400},
		{name: "all the first", samples: 400, hits: 400, want: false, wantSeen: 400},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var left, right fleet.Tally

			for i := range tt.samples {
				variant := "b"
				if i < tt.hits {
					variant = "a"
				}

				if i%2 == 0 {
					left.Add(&half, variant)
				} else {
					right.Add(&half, variant)
				}
			}

			left.Merge(&right)

			assert.Equal(t, tt.want, left.Check())
			assert.Equal(t, tt.wantSeen, left.Samples)
			assert.Equal(t, tt.hits, left.Hits)

			mean, bound := left.Expected()
			assert.InDelta(t, float64(tt.samples)/2, mean, 1e-9)
			assert.InDelta(t, fleet.Tolerance*10, bound, 1e-9)
		})
	}

	var skipped fleet.Tally

	skipped.Add(&fleet.Expectation{Kind: fleet.KindExact}, "a")
	assert.Zero(t, skipped.Samples, "an exact expectation is not a split")
}

func TestExpectation_Matches(t *testing.T) {
	t.Parallel()

	equal := func(want, got any) bool { return want == got }

	tests := []struct {
		value   any
		name    string
		variant string
		want    fleet.Expectation
		match   bool
	}{
		{
			name:    "exact",
			want:    fleet.Expectation{Kind: fleet.KindExact, Variant: "a", Value: 1},
			variant: "a",
			value:   1,
			match:   true,
		},
		{
			name:    "exact, other variant",
			want:    fleet.Expectation{Kind: fleet.KindExact, Variant: "a", Value: 1},
			variant: "b",
			value:   1,
		},
		{
			name:    "exact, other value",
			want:    fleet.Expectation{Kind: fleet.KindExact, Variant: "a", Value: 1},
			variant: "a",
			value:   2,
		},
		{
			name: "split, allowed", variant: "b", value: 2, match: true,
			want: fleet.Expectation{Kind: fleet.KindSplit, Values: map[string]any{"a": 1, "b": 2}},
		},
		{
			name: "split, not allowed", variant: "c", value: 3,
			want: fleet.Expectation{Kind: fleet.KindSplit, Values: map[string]any{"a": 1, "b": 2}},
		},
		{name: "inactive", want: fleet.Expectation{Kind: fleet.KindInactive}, variant: "a", value: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.match, tt.want.Matches(tt.variant, tt.value, equal))
		})
	}
}

func TestContext_Attrs(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	set := flt.Sets[0]

	plans, countries := map[string]bool{}, map[string]bool{}

	for i := range set.Contexts {
		ctx := &set.Contexts[i]
		assert.Equal(t, map[string]any{attrPlan: ctx.Plan, attrCountry: ctx.Country}, ctx.Attrs())
		assert.Equal(t, set.Name+"-ctx-"+string(rune('0'+i)), ctx.Key)

		plans[ctx.Plan], countries[ctx.Country] = true, true
	}

	assert.Len(t, plans, 3)
	assert.Len(t, countries, 4)
}

func TestFlag_Dates(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	now := flt.Now()
	set := flt.Sets[0]

	tests := []struct {
		wantPos func(d *fleet.Def) time.Time
		wantRel func(at, now time.Time) bool
		shape   fleet.Shape
	}{
		{
			shape:   fleet.ShapeRampBefore,
			wantPos: func(d *fleet.Def) time.Time { return d.Ramp.InitialAt },
			wantRel: time.Time.After,
		},
		{
			shape:   fleet.ShapeRampAfter,
			wantPos: func(d *fleet.Def) time.Time { return d.Ramp.EndAt },
			wantRel: time.Time.Before,
		},
		{
			shape:   fleet.ShapeStepPending,
			wantPos: func(d *fleet.Def) time.Time { return d.Steps[0].At },
			wantRel: time.Time.After,
		},
		{
			shape:   fleet.ShapeStepApplied,
			wantPos: func(d *fleet.Def) time.Time { return d.Steps[0].At },
			wantRel: time.Time.Before,
		},
		{
			shape:   fleet.ShapeWindowIn,
			wantPos: func(d *fleet.Def) time.Time { return d.Window.End },
			wantRel: time.Time.After,
		},
		{
			shape:   fleet.ShapeWindowOut,
			wantPos: func(d *fleet.Def) time.Time { return d.Window.End },
			wantRel: time.Time.Before,
		},
	}

	for _, tt := range tests {
		t.Run(string(tt.shape), func(t *testing.T) {
			t.Parallel()

			assert.True(t, tt.wantRel(tt.wantPos(flagOf(t, set, tt.shape).Def(fleet.First)), now))
		})
	}
}
