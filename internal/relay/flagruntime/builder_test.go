package flagruntime_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// buildAndCommit builds a content and commits it, as the engine does after the store.
func buildAndCommit(
	t *testing.T, b *flagruntime.Builder, c *flagruntime.Content,
) *flagruntime.Built {
	t.Helper()

	built, err := b.Build(context.Background(), c)
	require.NoError(t, err)

	b.Commit(built)

	return built
}

func rebuiltNames(built *flagruntime.Built) []string {
	out := make([]string, 0, len(built.Rebuilt))
	for _, rb := range built.Rebuilt {
		out = append(out, rb.Name)
	}

	return out
}

// baseObjs is four flag sets over three flags objects: a and b use f1, c and d use f3, b also uses f2.
func baseObjs(t *testing.T) objs {
	t.Helper()

	return objs{
		"f1": flagsObj(1, "x", "y"),
		"f2": flagsObj(1, "z"),
		"f3": flagsObj(1, "p", "q"),
		setsName: setsObj(t,
			fset("a", src("f1"), keyA),
			fset("b", src("f1", "f2"), keyB),
			fset("c", src("f3"), "key-c"),
			fset("d", src("f3"), "key-d"),
		),
	}
}

func TestBuilderStructuralSharing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		change          func(t *testing.T, base objs) objs
		name            string
		wantRebuilt     []string
		wantParsed      int
		wantReused      int
		wantCachedAfter int
		wantKeys        int
	}{
		{
			name:            "one flags object changes: only the flag sets that list it are rebuilt",
			change:          func(_ *testing.T, base objs) objs { return base.with(objs{"f1": flagsObj(2, "x", "y")}) },
			wantRebuilt:     []string{"a", "b"},
			wantParsed:      1,
			wantReused:      2,
			wantCachedAfter: 4,
			wantKeys:        4,
		},
		{
			name:            "a flags object listed by one flag set only",
			change:          func(_ *testing.T, base objs) objs { return base.with(objs{"f2": flagsObj(2, "z")}) },
			wantRebuilt:     []string{"b"},
			wantParsed:      1,
			wantReused:      3,
			wantCachedAfter: 4,
			wantKeys:        4,
		},
		{
			name:            "a new generation with the same objects rebuilds nothing and parses nothing",
			change:          func(_ *testing.T, base objs) objs { return base.with(nil) },
			wantRebuilt:     []string{},
			wantParsed:      0,
			wantReused:      4,
			wantCachedAfter: 4,
			wantKeys:        4,
		},
		{
			name: "a flag-set document changes: only the changed entry is rebuilt",
			change: func(t *testing.T, base objs) objs {
				t.Helper()

				return base.with(objs{setsName: setsObj(t,
					fset("a", src("f1"), keyA),
					fset("b", src("f1", "f2"), keyB),
					fset("c", src("f3"), "key-c", "key-c2"),
					fset("d", src("f3"), "key-d"),
				)})
			},
			wantRebuilt:     []string{"c"},
			wantParsed:      1,
			wantReused:      3,
			wantCachedAfter: 4,
			wantKeys:        5,
		},
		{
			name: "an object that no flag set lists is parsed and rebuilds nothing",
			change: func(_ *testing.T, base objs) objs {
				return base.with(objs{"unused": flagsObj(1, "u")})
			},
			wantRebuilt:     []string{},
			wantParsed:      1,
			wantReused:      4,
			wantCachedAfter: 5,
			wantKeys:        4,
		},
		{
			name: "removing an object drops its parse result",
			change: func(_ *testing.T, base objs) objs {
				return base.with(objs{"unused": flagsObj(1, "u")}).without("f2")
			},
			wantRebuilt:     []string{"b"},
			wantParsed:      1,
			wantReused:      3,
			wantCachedAfter: 4,
			wantKeys:        4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var parsed []flagruntime.ParseEvent

			b := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				OnParse: func(e flagruntime.ParseEvent) { parsed = append(parsed, e) },
			})
			base := baseObjs(t)
			first := buildAndCommit(t, b, content(1, base))

			assert.Equal(t, 4, first.Stats.Rebuilt, "first build creates every flag set")

			parsed = nil

			second := buildAndCommit(t, b, content(2, tt.change(t, base)))

			assert.Equal(t, tt.wantRebuilt, rebuiltNames(second))
			assert.Equal(t, tt.wantParsed, second.Stats.Parsed)
			assert.Len(t, parsed, tt.wantParsed)
			assert.Equal(t, tt.wantReused, second.Stats.Reused)
			assert.Equal(t, len(tt.wantRebuilt), second.Stats.Rebuilt)
			assert.Equal(t, tt.wantCachedAfter, b.CachedParses())

			for name, old := range first.Runtime.FlagSets {
				got := second.Runtime.FlagSets[name]
				if slices.Contains(tt.wantRebuilt, name) {
					assert.NotSame(t, old, got, "flag set %s must be rebuilt", name)

					continue
				}

				assert.Same(t, old, got, "flag set %s must be carried over by pointer", name)
			}

			assert.Len(t, second.Runtime.FlagSets, 4)
			assert.Len(t, second.Runtime.ByKey, tt.wantKeys)

			for key, fs := range second.Runtime.ByKey {
				assert.Same(
					t,
					second.Runtime.FlagSets[fs.Name],
					fs,
					"key %s routes to the flag set of the runtime",
					key,
				)
			}
		})
	}
}

func TestBuilderSharesFlagsBetweenFlagSets(t *testing.T) {
	t.Parallel()

	const sets = 100

	flagSets := make([]flagspec.FlagSet, 0, sets)
	for i := range sets {
		flagSets = append(
			flagSets,
			fset("set-"+string(rune('a'+i/26))+string(rune('a'+i%26)), src(sharedName), fmt.Sprintf("key-%d", i)),
		)
	}

	var parsed []flagruntime.ParseEvent

	b := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		OnParse: func(e flagruntime.ParseEvent) { parsed = append(parsed, e) },
	})
	built := buildAndCommit(t, b, content(1, objs{
		sharedName: flagsObj(1, "x", "y", "z"), setsName: setsObj(t, flagSets...),
	}))

	var sharedParses int

	for _, e := range parsed {
		if e.Kind == flagruntime.KindFlags {
			sharedParses++
		}
	}

	assert.Equal(t, 1, sharedParses, "a flags object listed by 100 flag sets is parsed once")
	require.Len(t, built.Runtime.FlagSets, sets)

	first := built.Runtime.FlagSets["set-aa"]
	require.NotNil(t, first)

	for name, fs := range built.Runtime.FlagSets {
		for _, flagName := range []string{"x", "y", "z"} {
			want, _ := first.Flag(flagName)
			got, ok := fs.Flag(flagName)
			assert.True(t, ok, "%s has flag %s", name, flagName)
			assert.Same(t, want, got, "%s shares flag %s by pointer", name, flagName)
		}
	}
}

func TestBuilderCostIsProportionalToTheChange(t *testing.T) {
	t.Parallel()

	const (
		objectCount   = 20
		setsPerObject = 10
	)

	objects := objs{}
	flagSets := make([]flagspec.FlagSet, 0, objectCount*setsPerObject)

	for o := range objectCount {
		name := "obj-" + string(rune('a'+o))
		objects[name] = flagsObj(o+1, "f1", "f2", "f3")

		for s := range setsPerObject {
			flagSets = append(
				flagSets,
				fset("set-"+name+"-"+string(rune('a'+s)), src(name), "key-"+name+"-"+string(rune('a'+s))),
			)
		}
	}

	objects[setsName] = setsObj(t, flagSets...)

	b := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	first := buildAndCommit(t, b, content(1, objects))

	require.Equal(t, objectCount*setsPerObject, first.Stats.Rebuilt)
	require.Equal(t, objectCount+1, first.Stats.Parsed)

	second := buildAndCommit(t, b, content(2, objects.with(objs{"obj-c": flagsObj(100, "f1", "f2", "f3")})))

	assert.Equal(t, 1, second.Stats.Parsed, "one changed object is parsed once")
	assert.Equal(t, setsPerObject, second.Stats.Rebuilt, "only the flag sets that list it are rebuilt")
	assert.Equal(t, objectCount*setsPerObject-setsPerObject, second.Stats.Reused)

	third := buildAndCommit(t, b, content(3, objects.with(objs{"obj-c": flagsObj(100, "f1", "f2", "f3")})))

	assert.Equal(t, 0, third.Stats.Parsed, "a no-op generation parses nothing")
	assert.Equal(t, 0, third.Stats.Rebuilt, "a no-op generation rebuilds nothing")
}

func TestBuilderKeepsUnchangedFlagsByPointerWithinAChangedObject(t *testing.T) {
	t.Parallel()

	b := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	objects := objs{
		"f1":     obj(flagruntime.KindFlags, join(flagsYAML(1, "same"), flagsYAML(1, "moves"))),
		setsName: setsObj(t, fset("a", src("f1"), keyA)),
	}
	first := buildAndCommit(t, b, content(1, objects))

	changed := join(flagsYAML(1, "same"), flagsYAML(2, "moves", "new"))
	second := buildAndCommit(t, b, content(2, objects.with(objs{"f1": obj(flagruntime.KindFlags, changed)})))

	oldSet, newSet := first.Runtime.FlagSets["a"], second.Runtime.FlagSets["a"]

	sameOld, _ := oldSet.Flag("same")
	sameNew, _ := newSet.Flag("same")
	movesOld, _ := oldSet.Flag("moves")
	movesNew, _ := newSet.Flag("moves")

	assert.Same(t, sameOld, sameNew, "a flag with the same definition keeps its pointer")
	assert.NotSame(t, movesOld, movesNew, "a flag with a new definition gets a new pointer")
	assert.Equal(t, []string{"moves", "new", "same"}, flagNames(newSet))
}

func TestBuilderEmptyContent(t *testing.T) {
	t.Parallel()

	b := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	built := buildAndCommit(t, b, content(1, objs{}))

	assert.Empty(t, built.Runtime.FlagSets)
	assert.Empty(t, built.Runtime.ByKey)
	assert.Equal(t, uint64(1), built.Runtime.Generation)
	assert.Equal(t, 0, built.Stats.Parsed)
}

func TestBuilderRejectsNilContentAndHonoursContext(t *testing.T) {
	t.Parallel()

	b := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	_, err := b.Build(context.Background(), nil)
	require.ErrorIs(t, err, flagruntime.ErrInvalidContent)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = b.Build(ctx, content(1, objs{}))
	require.ErrorIs(t, err, context.Canceled)
}

func TestBuilderDoesNotChangeBeforeCommit(t *testing.T) {
	t.Parallel()

	var parsed int

	b := flagruntime.NewBuilder(
		newService(t),
		flagruntime.BuilderOptions{OnParse: func(flagruntime.ParseEvent) { parsed++ }},
	)
	objects := baseObjs(t)

	_, err := b.Build(context.Background(), content(1, objects))
	require.NoError(t, err)

	assert.Equal(t, 0, b.CachedParses(), "an uncommitted build leaves the caches alone")

	built, err := b.Build(context.Background(), content(1, objects))
	require.NoError(t, err)

	assert.Equal(t, 8, parsed, "an uncommitted build is redone from scratch: 4 objects parsed twice")
	assert.Equal(t, 4, built.Stats.Rebuilt)
}

// The names aab and abk, and aac and abj, have name hashes that XOR to the same value: a build that told name sets
// apart by such a signature would take two replaced names for no change and keep the removed objects.
func TestBuilderSeesReplacedObjectNamesWhateverTheirHashes(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	doc := setsObj(t, fset("sa", src("aab"), keyA), fset("sb", src("abk"), keyB))

	first := buildAndCommit(t, builder, content(1, objs{
		"aab": flagsObj(1, "x"), "abk": flagsObj(2, "y"), setsName: doc,
	}))

	require.Equal(t, flagruntime.StateServing, first.Runtime.FlagSets["sa"].State)

	second := buildAndCommit(t, builder, content(2, objs{
		"aac": flagsObj(3, "x"), "abj": flagsObj(4, "y"), setsName: doc,
	}))

	assert.ElementsMatch(t, []string{"aac", "abj", setsName}, mapKeys(second.Runtime.Status.Objects))
	assert.Equal(
		t,
		flagruntime.StateDegraded,
		second.Runtime.FlagSets["sa"].State,
		"its source is gone: the flags are kept",
	)
	assert.Equal(t, flagruntime.StateDegraded, second.Runtime.FlagSets["sb"].State)

	codes := make([]flagspec.Code, 0, len(second.Runtime.Status.Entries))
	for _, entry := range second.Runtime.Status.Entries {
		codes = append(codes, entry.Code)
	}

	assert.Equal(t, []flagspec.Code{flagspec.CodeUnresolvedSource, flagspec.CodeUnresolvedSource}, codes)
}

func mapKeys[V any](in map[string]V) []string {
	out := make([]string, 0, len(in))
	for key := range in {
		out = append(out, key)
	}

	return out
}

// The same bytes that fail to decode under several formats, over many generations, hold one parse result at a time
// and none once the object is gone.
func TestFailedParsesAreReleasedWhateverTheFormat(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	bad := []byte("x: [unterminated")
	checksum := flagspec.ChecksumOf(bad).Value
	formats := []string{flagspec.FormatJSON, flagspec.FormatYAML, flagspec.FormatTOML}

	for gen := 1; gen <= 30; gen++ {
		object := flagruntime.Object{
			Kind:     flagruntime.KindFlags,
			Format:   formats[gen%len(formats)],
			Bytes:    bad,
			Checksum: checksum,
		}
		built := buildAndCommit(t, builder, content(uint64(gen), objs{"f1": object}))

		assert.Equal(t, flagruntime.ObjectInvalid, built.Runtime.Status.Objects["f1"].State)
		assert.Equal(t, 1, builder.CachedParses(), "generation %d", gen)
	}

	buildAndCommit(t, builder, content(31, objs{}))

	assert.Equal(t, 0, builder.CachedParses())
}

func TestFlagSetListingAKeyTwiceHasOneRoute(t *testing.T) {
	t.Parallel()

	const canary = "CANARY-REPEATED-KEY"

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	built := buildAndCommit(t, builder, content(1, objs{
		"f1":     flagsObj(1, "x"),
		setsName: setsObj(t, fset("a", src("f1"), canary, "other", canary)),
	}))

	assert.Len(t, built.Runtime.ByKey, 2)
	assert.Equal(t, 2, built.Runtime.FlagSets["a"].APIKeys)
	assert.Equal(t, 2, built.Runtime.Status.FlagSets["a"].APIKeys)
	assert.Equal(t, flagruntime.StateDegraded, built.Runtime.FlagSets["a"].State)

	require.Len(t, built.Runtime.Status.Entries, 1)

	entry := built.Runtime.Status.Entries[0]

	assert.Equal(t, flagspec.CodeDuplicateKey, entry.Code)
	assert.Equal(t, 0, entry.Index)
	assert.Equal(t, "a", entry.Name)
	assert.NotContains(t, entry.Reason, canary)
}

// A flag set that is the running holder of many keys keeps all of them against a new flag set that is first in
// the documents and declares the same keys.
func TestContestedKeysStayWithTheRunningOwner(t *testing.T) {
	t.Parallel()

	const keys = 3000

	declared := make([]string, keys)
	for idx := range declared {
		declared[idx] = fmt.Sprintf("key-%05d", idx)
	}

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	files := objs{"f1": flagsObj(1, "x")}

	buildAndCommit(t, builder, content(1, files.with(objs{docs2: setsObj(t, fset("holder", src("f1"), declared...))})))

	built := buildAndCommit(t, builder, content(2, files.with(objs{
		docs1: setsObj(t, fset("newcomer", src("f1"), declared...)),
		docs2: setsObj(t, fset("holder", src("f1"), declared...)),
	})))

	assert.Len(t, built.Runtime.ByKey, keys)
	assert.Equal(t, keys, built.Runtime.FlagSets["holder"].APIKeys)
	assert.Equal(t, 0, built.Runtime.FlagSets["newcomer"].APIKeys)

	owner, _ := routedSet(built.Runtime, declared[keys-1])

	assert.Equal(t, "holder", owner.Name)
}

// A long run of flag sets created and withdrawn leaves a bounded state: no part of the status, no route and no
// parse cache grows with the number of flag sets that ever existed.
func TestBuilderStateStaysBoundedUnderCreateAndWithdrawCycles(t *testing.T) {
	t.Parallel()

	const (
		cycles   = 10000
		wantCap  = 8
		stayName = "stay"
		stayKey  = "key-stay"
	)

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{WithdrawnCap: wantCap})
	flags := flagsObj(1, "x")
	generation := uint64(0)

	build := func(sets ...flagspec.FlagSet) *flagruntime.Built {
		generation++

		return buildAndCommit(t, builder, content(generation, objs{"f1": flags, setsName: setsObj(t, sets...)}))
	}

	stay := fset(stayName, src("f1"), stayKey)
	built := build(stay)

	var firstGone, lastGone string

	for cycle := range cycles {
		name := fmt.Sprintf("tmp-%d", cycle)

		build(stay, fset(name, src("f1"), "key-"+name))

		built = build(stay)

		if cycle == 0 {
			firstGone = name
		}

		lastGone = name
	}

	status := built.Runtime.Status

	assert.Equal(t, []string{stayName}, slices.Sorted(maps.Keys(status.FlagSets)))
	assert.Equal(t, []string{"f1", setsName}, slices.Sorted(maps.Keys(status.Objects)))
	assert.Empty(t, status.Entries)
	assert.Len(t, status.Withdrawn, wantCap)
	assert.Equal(t, lastGone, status.Withdrawn[wantCap-1].Name, "the newest is kept")
	assert.NotEqual(t, firstGone, status.Withdrawn[0].Name, "the oldest are dropped")

	_, stayRoute := built.Runtime.Route(stayKey)
	_, goneRoute := built.Runtime.Route("key-" + lastGone)
	_, firstRoute := built.Runtime.Route("key-" + firstGone)

	assert.Equal(t, flagruntime.RouteFlagSet, stayRoute)
	assert.Equal(t, flagruntime.RouteUnknown, goneRoute)
	assert.Equal(t, flagruntime.RouteUnknown, firstRoute)
	assert.LessOrEqual(t, builder.CachedParses(), 2, "parse results of withdrawn documents are dropped")
}

// TestBuilder_QueryOverALimit checks what a query over a limit does to a flags object: the flag is rejected like
// any flag that fails validation, it keeps its last good definition, the other flags of the object are served, and the
// reason that /info shows names the limit and does not quote the query.
func TestBuilder_QueryOverALimit(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("UXk3V3ZNazM=")

	good := "good:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n" +
		"bad:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n" +
		"  targeting:\n    - query: 'a eq 1'\n      variation: on\n"
	over := "good:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n" +
		"bad:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n" +
		"  targeting:\n    - query: '" + strings.Repeat("(", 201) + secret + " eq 1" + strings.Repeat(")", 201) +
		"'\n      variation: on\n"

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	first := objs{"f1": obj(flagruntime.KindFlags, []byte(good)), setsName: setsObj(t, fset("a", src("f1"), keyA))}

	buildAndCommit(t, builder, content(1, first))

	built := buildAndCommit(t, builder, content(2, first.with(objs{"f1": obj(flagruntime.KindFlags, []byte(over))})))
	status := built.Runtime.Status.Objects["f1"]

	require.Len(t, status.Rejected, 1)
	assert.Equal(t, "bad", status.Rejected[0].Flag)
	assert.True(t, status.Rejected[0].Kept, "the flag keeps its last good definition")
	assert.Contains(t, status.Rejected[0].Reason, "the nesting depth is 201, the limit is 200")
	assert.NotContains(t, status.Rejected[0].Reason, secret)
	assert.Equal(t, flagruntime.ObjectOK, status.State)

	served := built.Runtime.FlagSets["a"]
	_, ok := served.Flag("good")
	assert.True(t, ok, "the other flags of the object are served")
}

func TestBuilder_ObjectUnknownFields(t *testing.T) {
	t.Parallel()

	svc := newService(t)

	twelveExtras := func() []byte {
		var buf strings.Builder

		_, _ = buf.WriteString("f:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n")

		for i := range 12 {
			fmt.Fprintf(&buf, "  future%02d: true\n", i)
		}

		return []byte(buf.String())
	}()

	tests := []struct {
		build      func(t *testing.T) objs
		wantValue  any
		name       string
		objectName string
		wantKind   string
		wantPaths  []string
		wantCount  int
	}{
		{
			name:       "flags object reports unknown fields while serving",
			objectName: "a",
			wantKind:   flagruntime.KindFlags,
			wantCount:  2,
			wantPaths:  []string{"f.defaultRule.extraRule", "f.extraFlag"},
			wantValue:  int(1),
			build: func(t *testing.T) objs {
				t.Helper()

				raw := []byte(
					"f:\n  extraFlag: secret\n  defaultRule:\n    extraRule: 1\n    variation: v\n" +
						"  variations: {v: 1}\n",
				)

				return objs{
					"a":      obj(flagruntime.KindFlags, raw),
					setsName: setsObj(t, fset("s", src("a"), keyA)),
				}
			},
		},
		{
			name:       "flag paths are bounded at ten",
			objectName: "a",
			wantKind:   flagruntime.KindFlags,
			wantCount:  12,
			wantValue:  int(1),
			wantPaths: []string{
				"f.future00", "f.future01", "f.future02", "f.future03", "f.future04",
				"f.future05", "f.future06", "f.future07", "f.future08", "f.future09",
			},
			build: func(t *testing.T) objs {
				t.Helper()

				return objs{
					"a":      obj(flagruntime.KindFlags, twelveExtras),
					setsName: setsObj(t, fset("s", src("a"), keyA)),
				}
			},
		},
		{
			name:       "toml flags object leaves unknown fields zero",
			objectName: "a",
			wantKind:   flagruntime.KindFlags,
			wantCount:  0,
			wantValue:  int64(1),
			wantPaths:  nil,
			build: func(t *testing.T) objs {
				t.Helper()

				toml := []byte("[f]\n[f.variations]\nv = 1\n[f.defaultRule]\nvariation = \"v\"\n")

				return objs{
					"a": {
						Kind: flagruntime.KindFlags, Format: flagspec.FormatTOML,
						Checksum: flagspec.ChecksumOf(toml).Value, Bytes: toml,
					},
					setsName: setsObj(t, fset("s", src("a"), keyA)),
				}
			},
		},
		{
			name:       "flagSets document reports unknown fields",
			objectName: setsName,
			wantKind:   flagruntime.KindFlagSets,
			wantCount:  1,
			wantValue:  int(1),
			wantPaths:  []string{"extraTop"},
			build: func(t *testing.T) objs {
				t.Helper()

				doc := []byte("apiVersion: semaphore/v1\nkind: FlagSet\nextraTop: 1\n" +
					"flagSets:\n  - name: s\n    sources: [a]\n    apiKeys: [key-a]\n")

				return objs{
					"a":      flagsObj(1, "f"),
					setsName: obj(flagruntime.KindFlagSets, doc),
				}
			},
		},
		{
			name:       "very long flag path is bounded at max bytes",
			objectName: "a",
			wantKind:   flagruntime.KindFlags,
			wantCount:  1,
			wantValue:  int(1),
			wantPaths:  []string{"f." + strings.Repeat("k", flagruntime.MaxUnknownFieldPathBytes-2)},
			build: func(t *testing.T) objs {
				t.Helper()

				raw := []byte(fmt.Sprintf(
					"f:\n  %s: secret\n  defaultRule: {variation: v}\n  variations: {v: 1}\n",
					strings.Repeat("k", 200),
				))

				return objs{
					"a":      obj(flagruntime.KindFlags, raw),
					setsName: setsObj(t, fset("s", src("a"), keyA)),
				}
			},
		},
		{
			name:       "newline in unknown flag key is replaced with space",
			objectName: "a",
			wantKind:   flagruntime.KindFlags,
			wantCount:  1,
			wantValue:  int(1),
			wantPaths:  []string{"f.line1 line2"},
			build: func(t *testing.T) objs {
				t.Helper()

				raw := []byte(
					"\"f\":\n  \"line1\\nline2\": secret\n  \"defaultRule\": {\"variation\": \"v\"}\n" +
						"  \"variations\": {\"v\": 1}\n",
				)

				return objs{
					"a":      obj(flagruntime.KindFlags, raw),
					setsName: setsObj(t, fset("s", src("a"), keyA)),
				}
			},
		},
		{
			name:       "segments document reports unknown fields",
			objectName: "segs",
			wantKind:   flagruntime.KindSegments,
			wantCount:  1,
			wantValue:  int(1),
			wantPaths:  []string{"extraSeg"},
			build: func(t *testing.T) objs {
				t.Helper()

				seg := []byte("apiVersion: semaphore/v1\nkind: Segments\nextraSeg: true\n" +
					"segments:\n  - name: beta\n    members: [u1]\n")

				return objs{
					"a":      flagsObj(1, "f"),
					"segs":   obj(flagruntime.KindSegments, seg),
					setsName: setsObj(t, fset("s", src("a"), keyA)),
				}
			},
		},
	}

	for i := range tests {
		tt := &tests[i]
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
			built, err := builder.Build(t.Context(), content(1, tt.build(t)))
			require.NoError(t, err)
			builder.Commit(built)

			status := built.Runtime.Status.Objects[tt.objectName]
			require.NotNil(t, status)
			assert.Equal(t, tt.wantKind, status.Kind)
			assert.Equal(t, tt.wantCount, status.UnknownFields)
			assert.Equal(t, tt.wantPaths, status.UnknownFieldPaths)

			for _, fieldPath := range status.UnknownFieldPaths {
				assert.LessOrEqual(t, len(fieldPath), flagruntime.MaxUnknownFieldPathBytes)
				assert.True(t, utf8.ValidString(fieldPath))
				assert.NotContains(t, fieldPath, "\n")
			}

			assert.Equal(t, tt.wantValue, value(built.Runtime.ByKey[keyA], "f"))
		})
	}
}

// An object whose bytes do not decode reports the decoder error; a stale or missing state reports its own reason;
// when the same undecodable bytes come back as ok the decoder error is reported again, without parsing them again.
func TestUndecodableObjectReportsTheDecoderErrorAgain(t *testing.T) {
	t.Parallel()

	const staleReason = "etag unchanged"

	tests := []struct {
		name                string
		kind                string
		bad                 []byte
		good                func(t *testing.T) []byte
		objects             func(t *testing.T, object flagruntime.Object) objs
		wantDecoderReason   string // a part of the error that the decoder reports for the bad bytes
		wantStatesInOrder   []flagruntime.ObjectState
		wantReasonsContains []string
	}{
		{
			name: "flags object", kind: flagruntime.KindFlags, bad: []byte("x: [unterminated"),
			good: func(*testing.T) []byte { return flagsYAML(1, "x") },
			objects: func(t *testing.T, object flagruntime.Object) objs {
				t.Helper()

				return objs{"f1": object, setsName: setsObj(t, fset("a", src("f1"), keyA))}
			},
			wantDecoderReason: "decoding the flags",
		},
		{
			name: "flag-set document", kind: flagruntime.KindFlagSets, bad: []byte("flagSets: [unterminated"),
			good: func(t *testing.T) []byte {
				t.Helper()

				return setsObj(t, fset("a", src("f1"), keyA)).Bytes
			},
			objects: func(t *testing.T, object flagruntime.Object) objs {
				t.Helper()

				return objs{"f1": flagsObj(1, "x"), setsName: object}
			},
			wantDecoderReason: "flagspec: decode",
		},
	}

	for idx := range tests {
		tests[idx].wantStatesInOrder = []flagruntime.ObjectState{
			flagruntime.ObjectOK, flagruntime.ObjectInvalid, flagruntime.ObjectStale,
			flagruntime.ObjectInvalid, flagruntime.ObjectOK,
		}
		tests[idx].wantReasonsContains = []string{
			"",
			tests[idx].wantDecoderReason,
			staleReason,
			tests[idx].wantDecoderReason,
			"",
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parses := 0
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				OnParse: func(event flagruntime.ParseEvent) {
					if event.Kind == tt.kind {
						parses++
					}
				},
			})
			withBytes := func(data []byte) flagruntime.Object {
				return flagruntime.Object{
					Kind:     tt.kind,
					Format:   flagspec.FormatYAML,
					Bytes:    data,
					Checksum: flagspec.ChecksumOf(data).Value,
				}
			}
			stale := flagruntime.Object{Kind: tt.kind, State: flagruntime.ObjectStale, Reason: staleReason}
			sequence := []flagruntime.Object{
				withBytes(tt.good(t)), withBytes(tt.bad), stale, withBytes(tt.bad), withBytes(tt.good(t)),
			}

			parsesAfterTheBadBytes := 0

			for step, object := range sequence {
				status := buildAndCommitStatus(t, builder, tt.objects(t, object))[objectName(tt.kind)]

				assert.Equal(t, tt.wantStatesInOrder[step], status.State, "state at step %d", step)
				assert.Contains(t, status.Reason, tt.wantReasonsContains[step], "reason at step %d", step)

				if step == 1 {
					parsesAfterTheBadBytes = parses
				}
			}

			assert.Equal(
				t,
				parsesAfterTheBadBytes,
				parses-1,
				"only the fixed bytes were parsed after the first failure",
			)
		})
	}
}

func objectName(kind string) string {
	if kind == flagruntime.KindFlags {
		return "f1"
	}

	return setsName
}

// buildAndCommitStatus builds a content (the builder does not look at generations) and returns the status of
// the objects.
func buildAndCommitStatus(t *testing.T, builder *flagruntime.Builder, in objs) map[string]*flagruntime.ObjectStatus {
	t.Helper()

	return buildAndCommit(t, builder, content(1, in)).Runtime.Status.Objects
}

// TestBuilder_FlagWarnings checks what a flag with a time setting that cannot work does to its flags object: the flag
// is served as GO Feature Flag serves it (see TestInternalFlag_Value_ExperimentationBoundary in the flag definitions),
// the status of the object lists one warning for it, and nothing is logged, at the first load or at a reload of the
// same content.
func TestBuilder_FlagWarnings(t *testing.T) {
	t.Parallel()

	const (
		early = "2030-01-01T00:00:00Z"
		late  = "2030-02-01T00:00:00Z"
		head  = "f:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n"
	)

	tests := []struct {
		name         string
		experiment   string
		wantWarnings []flagruntime.FlagWarning
	}{
		{
			name: "end before start", experiment: "start: " + late + ", end: " + early,
			wantWarnings: []flagruntime.FlagWarning{{
				Flag: "f",
				Reason: "experimentation: the experimentation ends (" + early + ") before it starts (" + late +
					"): no instant is inside the window",
			}},
		},
		{name: "start equal to end", experiment: "start: " + early + ", end: " + early},
		{name: "only a start", experiment: "start: " + early},
		{name: "only an end", experiment: "end: " + early},
		{name: "a valid window", experiment: "start: " + early + ", end: " + late},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
			files := objs{
				"f1":     obj(flagruntime.KindFlags, []byte(head+"  experimentation: {"+tt.experiment+"}\n")),
				setsName: setsObj(t, fset("a", src("f1"), keyA)),
			}

			built := buildAndCommit(t, builder, content(1, files))
			status := built.Runtime.Status.Objects["f1"]

			assert.Equal(t, flagruntime.ObjectOK, status.State)
			assert.Equal(t, tt.wantWarnings, status.Warnings)
			assert.Empty(t, status.Rejected, "the flag is accepted")

			// a reload of other content (a second object changes) does not report or log the flag again
			other := objs{"f2": obj(flagruntime.KindFlags, []byte(head))}
			again := buildAndCommit(t, builder, content(2, files.with(other)))
			assert.Equal(t, tt.wantWarnings, again.Runtime.Status.Objects["f1"].Warnings)
			assert.Empty(t, logs.String(), "the warning is in the status, never in the log")
		})
	}
}
