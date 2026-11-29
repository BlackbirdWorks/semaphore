package fleet_test

import (
	"bytes"
	"maps"
	"regexp"
	"slices"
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
		wantReason  string
		wantKind    fleet.Kind
	}{
		{
			shape: fleet.ShapeStatic, wantReason: fleet.ReasonStatic,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Default },
		},
		{
			shape:       fleet.ShapeAll,
			wantReason:  fleet.ReasonStatic,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Default },
		},
		{shape: fleet.ShapeSplit, wantReason: fleet.ReasonSplit, wantKind: fleet.KindExact},
		{
			shape: fleet.ShapeRampBefore, wantReason: fleet.ReasonSplit,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Ramp.Initial },
		},
		{
			shape: fleet.ShapeRampInside, wantReason: fleet.ReasonSplit,
			wantKind: fleet.KindExact,
		},
		{
			shape: fleet.ShapeRampAfter, wantReason: fleet.ReasonSplit,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Ramp.End },
		},
		{
			shape: fleet.ShapeStepApplied, wantReason: fleet.ReasonStatic,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Steps[0].Default },
		},
		{
			shape: fleet.ShapeStepPending, wantReason: fleet.ReasonStatic,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Default },
		},
		{
			shape: fleet.ShapeWindowIn, wantReason: fleet.ReasonStatic,
			wantKind:    fleet.KindExact,
			wantVariant: func(d *fleet.Def) string { return d.Default },
		},
		{shape: fleet.ShapeWindowOut, wantReason: fleet.ReasonDisabled, wantKind: fleet.KindInactive},
	}

	for _, tt := range tests {
		t.Run(string(tt.shape), func(t *testing.T) {
			t.Parallel()

			flag := flagOf(t, set, tt.shape)

			for i := range set.Contexts {
				ctx := &set.Contexts[i]
				got := flag.Expect(fleet.First, ctx, now)

				require.Equal(t, tt.wantKind, got.Kind)
				assert.Equal(t, tt.wantReason, got.Reason)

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

			// a rule with a split: the bucket picks, and the reason says so; the others get the default
			wantReason := fleet.ReasonDefault
			if ctx.Plan == ruleSplit.Def(fleet.First).Rules[0].Preds[0].Values[0] {
				wantReason = fleet.ReasonTargetingMatchSplit
			}

			assert.Equal(t, wantReason, ruleSplit.Expect(fleet.First, ctx, now).Reason)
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

func TestFlag_Expect_Ramp(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	now := flt.Now()
	seen := map[bool]int{}

	for _, set := range flt.Sets {
		flag := flagOf(t, set, fleet.ShapeRampInside)
		ramp := flag.Def(fleet.First).Ramp

		// the window is 10,000 s and the instant 2,500 s in: 25% of the buckets have the end variation
		assert.InDelta(t, 10000.0, ramp.EndAt.Sub(ramp.InitialAt).Seconds(), 0)
		assert.InDelta(t, 2500.0, now.Sub(ramp.InitialAt).Seconds(), 0)

		for i := range set.Contexts {
			ctx := &set.Contexts[i]
			atEnd := fleet.Bucket(flag.Key, ctx.Key, 100000) < 25000

			want := ramp.Initial
			if atEnd {
				want = ramp.End
			}

			assert.Equal(t, want, flag.Expect(fleet.First, ctx, now).Variant)

			seen[atEnd]++
		}
	}

	assert.Positive(t, seen[true], "a context has the end variation")
	assert.Positive(t, seen[false], "a context has the initial variation")
}

// The flag and key of the first golden rows.
const (
	goldenFlag = "set-0001-f0004-percent-split"
	goldenKey  = "set-0001-ctx-0"
)

func TestBucket(t *testing.T) {
	t.Parallel()

	// golden values, computed once with the hash of the engine for the same inputs
	tests := []struct {
		flag, key string
		mod, want uint32
	}{
		{goldenFlag, goldenKey, 100000, 5866},
		{goldenFlag, goldenKey, 1000, 866},
		{goldenFlag, goldenKey, 150000, 105866},
		{"f", "k", 100000, 44374},
		{"f", "k", 1000, 374},
		{"set-0000-f0005-rule-split", "set-0000-ctx-7", 100000, 76853},
		{"set-0000-f0005-rule-split", "set-0000-ctx-7", 150000, 26853},
		{"", "a", 100000, 2220},
		{"flag", "", 100000, 72471},
		{"set-0299-f0099-percent-split", "set-0299-ctx-3", 100000, 37365},
	}

	for _, tt := range tests {
		t.Run(tt.flag+"/"+tt.key, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, fleet.Bucket(tt.flag, tt.key, tt.mod))
		})
	}
}

func TestExpectation_Split(t *testing.T) {
	t.Parallel()

	flt := newFleet(t, 7, fleet.SizeSmall())
	now := flt.Now()

	// a 50/50 split follows the bucket: the names are sorted and walked in reverse, so the greater name owns the
	// lower half
	seen := map[bool]int{}

	for _, set := range flt.Sets {
		flag := flagOf(t, set, fleet.ShapeSplit)
		names := slices.Sorted(maps.Keys(flag.Def(fleet.First).Split))

		for i := range set.Contexts {
			ctx := &set.Contexts[i]
			want := names[0]

			if fleet.Bucket(flag.Key, ctx.Key, 100000) < 50000 {
				want = names[1]
			}

			got := flag.Expect(fleet.First, ctx, now)
			assert.Equal(t, want, got.Variant)
			assert.Equal(t, fleet.ReasonSplit, got.Reason)

			seen[got.Variant == names[0]]++
		}
	}

	assert.Positive(t, seen[true], "a context gets the first name of a split")
	assert.Positive(t, seen[false], "a context gets the second name of a split")
}

func TestExpectation_Reason(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reason    string
		wantOFREP string
	}{
		{reason: fleet.ReasonStatic, wantOFREP: "STATIC"},
		{reason: fleet.ReasonDefault, wantOFREP: "STATIC"},
		{reason: fleet.ReasonSplit, wantOFREP: "SPLIT"},
		{reason: fleet.ReasonTargetingMatch, wantOFREP: "TARGETING_MATCH"},
		{reason: fleet.ReasonTargetingMatchSplit, wantOFREP: "SPLIT"},
		{reason: fleet.ReasonDisabled, wantOFREP: "DISABLED"},
	}

	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			t.Parallel()

			want := fleet.Expectation{Reason: tt.reason}
			assert.Equal(t, tt.wantOFREP, want.OFREPReason())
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

// TestObjects_TrackEvents pins that the documents are the same with and without TrackEvents, except that the flags turn
// event collection on.
func TestObjects_TrackEvents(t *testing.T) {
	t.Parallel()

	for _, gen := range []int{fleet.First, fleet.Reload} {
		off, err := newFleet(t, seed, fleet.SizeSmall()).Objects(gen)
		require.NoError(t, err)

		onFleet, err := fleet.New(
			&fleet.Config{Now: clock.Now(), Size: fleet.SizeSmall(), Seed: seed, TrackEvents: true},
		)
		require.NoError(t, err)

		tracked, err := onFleet.Objects(gen)
		require.NoError(t, err)
		require.Len(t, tracked, len(off))

		flagFiles := 0

		for i := range off {
			assert.Equal(t, off[i].Name, tracked[i].Name)
			assert.Equal(t, off[i].Kind, tracked[i].Kind)

			if off[i].Kind != controlplane.KindFlags {
				assert.Equal(t, off[i].Body, tracked[i].Body, "%s is not a flag file", off[i].Name)

				continue
			}

			flagFiles++

			assert.NotContains(t, string(off[i].Body), "trackEvents: true", off[i].Name)
			assert.Contains(t, string(off[i].Body), "trackEvents: false", off[i].Name)
			assert.NotContains(t, string(tracked[i].Body), "trackEvents: false", tracked[i].Name)
			assert.Equal(
				t,
				bytes.ReplaceAll(
					off[i].Body,
					[]byte("trackEvents: false"),
					[]byte("trackEvents: true"),
				),
				tracked[i].Body,
				tracked[i].Name,
			)
		}

		assert.Equal(t, fleet.SizeSmall().FlagSets, flagFiles)
	}
}
