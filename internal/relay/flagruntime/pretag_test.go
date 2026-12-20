package flagruntime_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	scheduledFlagName   = "scheduled-flag"
	experimentFlagName  = "experiment-flag"
	rampDefaultName     = "ramp-default-flag"
	rampRuleName        = "ramp-rule-flag"
	percentageFlagName  = "percentage-flag"
	disabledFlagName    = "disabled-flag"
	preTagExtraFlagYAML = `
scheduled-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {name: default, variation: new}
experiment-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2025-06-10T00:00:00Z
    end: 2025-06-20T00:00:00Z
ramp-default-flag:
  variations: {on: true, off: false}
  defaultRule:
    name: ramp
    progressiveRollout:
      initial: {variation: off, percentage: 0, date: 2025-06-01T00:00:00Z}
      end: {variation: on, percentage: 100, date: 2025-07-01T00:00:00Z}
ramp-rule-flag:
  variations: {on: true, off: false}
  targeting:
    - name: ramp
      query: 'tier eq "vip"'
      progressiveRollout:
        initial: {variation: off, percentage: 0, date: 2025-06-01T00:00:00Z}
        end: {variation: on, percentage: 100, date: 2025-07-01T00:00:00Z}
  defaultRule: {name: default, variation: off}
percentage-flag:
  variations: {a: a, b: b}
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
disabled-flag:
  disable: true
  variations: {a: 1, b: 2}
  defaultRule: {name: default, variation: a}
`
	cleanFlagYAML = "clean-flag:\n  variations: {on: true, off: false}\n" +
		"  defaultRule: {name: default, variation: off}\n"
	preTagEditedFlagYAML = "clean-flag:\n  variations: {on: true, off: false}\n" +
		"  defaultRule: {name: default, variation: on}\n"
	cleanSetName = "clean"
	bareSetName  = "bare"
	missingFlag  = "no-such-flag"
	regionKey    = "region"
	keyC         = "key-c"
)

func preTagRuntime(t *testing.T) *flagruntime.Runtime {
	t.Helper()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	return buildAndCommit(t, builder, content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(useFlagsYAML+preTagExtraFlagYAML)),
		"f2":      obj(flagruntime.KindFlags, []byte(cleanFlagYAML)),
		segObject: segObj(useSegments),
		setsName: setsObj(t,
			flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
			},
			flagspec.FlagSet{Name: bareSetName, Sources: src("f1"), APIKeys: []string{keyB}},
			flagspec.FlagSet{Name: cleanSetName, Sources: src("f2"), APIKeys: []string{keyC}},
		),
	})).Runtime
}

// PreTaggable is true when every flag that a bulk evaluation evaluates has an answer that is a function of the flag set
// and of the request context alone: a flag with a scheduled rollout, an experimentation, a progressive rollout (default
// rule or any rule), a dynamic segment or a segment that the flag set cannot resolve makes the evaluation of the
// requests that include it not pre-taggable. A name that the flag set does not hold is not evaluated.
func TestFlagSet_PreTaggable(t *testing.T) {
	t.Parallel()

	run := preTagRuntime(t)

	tests := []struct {
		name string
		set  string
		keys []string
		want bool
	}{
		{name: "plain flag", set: "a", keys: []string{plainFlagName}, want: true},
		{name: "rule flag", set: "a", keys: []string{"meta-static-flag"}, want: true},
		{name: "percentage flag", set: "a", keys: []string{percentageFlagName}, want: true},
		{name: "disabled flag", set: "a", keys: []string{disabledFlagName}, want: true},
		{name: "static segment", set: "a", keys: []string{staticFlagName}, want: true},
		{name: "scheduled rollout", set: "a", keys: []string{scheduledFlagName}},
		{name: "experimentation", set: "a", keys: []string{experimentFlagName}},
		{name: "progressive rollout of the default rule", set: "a", keys: []string{rampDefaultName}},
		{name: "progressive rollout of a rule", set: "a", keys: []string{rampRuleName}},
		{name: "dynamic segment", set: "a", keys: []string{dynFlagName}},
		{name: "static and dynamic segment", set: "a", keys: []string{mixedFlagName}},
		{name: "segment that the flag set cannot resolve", set: bareSetName, keys: []string{staticFlagName}},
		{name: "one flag of the list is not", set: "a", keys: []string{plainFlagName, scheduledFlagName}},
		{name: "every flag of the list is", set: "a", keys: []string{plainFlagName, staticFlagName}, want: true},
		{
			name: "name that the flag set does not hold",
			set:  "a",
			keys: []string{plainFlagName, missingFlag},
			want: true,
		},
		{name: "only unknown names", set: "a", keys: []string{missingFlag}, want: true},
		{name: "every flag of a flag set that has a time flag", set: "a"},
		{name: "every flag of a flag set that has none", set: cleanSetName, want: true},
		{name: "list of a flag set that has none", set: cleanSetName, keys: []string{cleanFlagName}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, run.FlagSets[tt.set].PreTaggable(tt.keys))
		})
	}

	t.Run("nil flag set", func(t *testing.T) {
		t.Parallel()

		var none *flagruntime.FlagSet

		assert.False(t, none.PreTaggable([]string{plainFlagName}))
	})
}

// PreTag says what an answer is made from: the name, state, content hash, enrichment hash and size of the flag set. Two
// evaluators with another enrichment tag differently; a flag set that changed has another content hash; a rebuild of
// the same content keeps it; a flag set with a time flag has no tag for the evaluation of all of its flags.
func TestEvaluator_PreTag(t *testing.T) {
	t.Parallel()

	run := preTagRuntime(t)
	plain := flagruntime.NewEvaluator(newService(t), nil)
	enriched := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "eu"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	other := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "us"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	perSet := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "eu"},
		FlagSetEnrichment:           map[string]map[string]any{"clean": {regionKey: "us"}},
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	unhashable := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{"fn": func() {}},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})

	keys := []string{plainFlagName}

	base, ok := plain.PreTag(run.FlagSets["a"], keys)
	require.True(t, ok)

	withEnrichment, ok := enriched.PreTag(run.FlagSets["a"], keys)
	require.True(t, ok)

	withOther, ok := other.PreTag(run.FlagSets["a"], keys)
	require.True(t, ok)

	clean, ok := plain.PreTag(run.FlagSets[cleanSetName], nil)
	require.True(t, ok)

	cleanPerSet, ok := perSet.PreTag(run.FlagSets[cleanSetName], nil)
	require.True(t, ok)

	cleanDefault, ok := perSet.PreTag(run.FlagSets["a"], keys)
	require.True(t, ok)

	assert.Equal(t, flagruntime.PreTag{
		Name: "a", State: flagruntime.StateServing, Content: base.Content, Enrichment: base.Enrichment,
	}, base, "name and state of the flag set, no size for a list")
	assert.NotEqual(t, run.FlagSets["a"].Hash, base.Content, "a list is not the flag set")
	assert.Equal(t, flagruntime.PreTag{
		Name: cleanSetName, State: flagruntime.StateServing, Content: run.FlagSets[cleanSetName].Hash,
		Enrichment: clean.Enrichment, Flags: 1,
	}, clean, "every flag: the hash and the size of the flag set")
	assert.NotEqual(t, base.Enrichment, withEnrichment.Enrichment, "an enrichment")
	assert.NotEqual(t, withEnrichment.Enrichment, withOther.Enrichment, "another value of the enrichment")
	assert.NotEqual(t, clean.Enrichment, cleanPerSet.Enrichment, "the enrichment of one flag set")
	assert.Equal(t, withEnrichment.Enrichment, cleanDefault.Enrichment, "the default enrichment of the others")
	assert.NotEqual(t, base.Content, clean.Content, "another content")

	otherList, ok := plain.PreTag(run.FlagSets["a"], []string{staticFlagName})
	require.True(t, ok)
	assert.NotEqual(t, base.Content, otherList.Content, "another flag")

	twoList, ok := plain.PreTag(run.FlagSets["a"], []string{plainFlagName, missingFlag})
	require.True(t, ok)
	assert.NotEqual(t, base.Content, twoList.Content, "a name that the flag set does not hold is part of the list")

	again := preTagRuntime(t)
	rebuilt, ok := plain.PreTag(again.FlagSets["a"], keys)
	require.True(t, ok)
	assert.Equal(t, base, rebuilt, "the same content has the same tag inputs")

	_, ok = plain.PreTag(run.FlagSets["a"], []string{scheduledFlagName})
	assert.False(t, ok, "a scheduled flag")

	_, ok = plain.PreTag(run.FlagSets["a"], nil)
	assert.False(t, ok, "every flag of a flag set with a time flag")

	_, ok = plain.PreTag(nil, keys)
	assert.False(t, ok, "no flag set")

	_, ok = unhashable.PreTag(run.FlagSets["a"], keys)
	assert.False(t, ok, "an enrichment that has no JSON form")

	t.Run("reload", func(t *testing.T) {
		t.Parallel()

		testPreTagAfterAReload(t)
	})

	t.Run("static segment", func(t *testing.T) {
		t.Parallel()

		testPreTagAfterASegmentChange(t)
	})
}

// A change to the members of a static segment that a requested flag uses changes the content of the list, and a change
// to the members of a segment that the flag does not use does not.
func testPreTagAfterASegmentChange(t *testing.T) {
	t.Helper()

	eval := flagruntime.NewEvaluator(newService(t), nil)

	build := func(members string) *flagruntime.FlagSet {
		builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
		segments := segHeader + "  - name: beta\n    members: [" + members + "]\n" +
			"  - name: audience\n    connection: audiences\n"

		return buildAndCommit(t, builder, content(1, objs{
			"f1":      obj(flagruntime.KindFlags, []byte(useFlagsYAML)),
			segObject: segObj(segments),
			setsName: setsObj(t, flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
			}),
		})).Runtime.FlagSets["a"]
	}

	contentOf := func(set *flagruntime.FlagSet, flag string) uint64 {
		tag, ok := eval.PreTag(set, []string{flag})
		require.True(t, ok, flag)

		return tag.Content
	}

	before, after := build("alice"), build("alice, bob")

	assert.NotEqual(
		t,
		contentOf(before, staticFlagName),
		contentOf(after, staticFlagName),
		"a flag that uses the segment",
	)
	assert.Equal(t, contentOf(before, plainFlagName), contentOf(after, plainFlagName), "a flag that does not")
}

// A reload that changes a flag changes the content hash of the flag set, and so every tag made from it.
func testPreTagAfterAReload(t *testing.T) {
	t.Helper()

	eval := flagruntime.NewEvaluator(newService(t), nil)
	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	build := func(yaml string) *flagruntime.FlagSet {
		return buildAndCommit(t, builder, content(1, objs{
			"f1":     obj(flagruntime.KindFlags, []byte(yaml)),
			setsName: setsObj(t, flagspec.FlagSet{Name: "a", Sources: src("f1"), APIKeys: []string{keyA}}),
		})).Runtime.FlagSets["a"]
	}

	before, ok := eval.PreTag(build(cleanFlagYAML), nil)
	require.True(t, ok)

	same, ok := eval.PreTag(build(cleanFlagYAML), nil)
	require.True(t, ok)

	changed, ok := eval.PreTag(
		build(cleanFlagYAML+"other-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n"),
		nil,
	)
	require.True(t, ok)

	edited, ok := eval.PreTag(build(preTagEditedFlagYAML), nil)
	require.True(t, ok)

	assert.Equal(t, before, same, "a rebuild of the same flags")
	assert.NotEqual(t, before.Content, changed.Content, "a flag added")
	assert.NotEqual(t, before.Content, edited.Content, "a flag edited")
	assert.NotEqual(t, changed.Content, edited.Content)
}

// stateCollector collects what EachFlagState visits.
type stateCollector struct {
	states map[string]flagstate.FlagState
	keys   []string
	expect []int
}

func (c *stateCollector) Expect(count int) { c.expect = append(c.expect, count) }

func (c *stateCollector) Visit(key string, state *flagstate.FlagState) {
	if c.states == nil {
		c.states = map[string]flagstate.FlagState{}
	}

	c.keys = append(c.keys, key)
	c.states[key] = *state
}

// unknownNames is count names that no flag set holds, with the given names among them.
func unknownNames(count int, names ...string) []string {
	out := slices.Clone(names)

	for i := range count {
		out = append(out, "unknown-"+strconv.Itoa(i))
	}

	return out
}

// EachFlagState hands the state of each flag to the visitor in ascending key order, each flag once, and the states are
// the ones of GetFlagStates for the same request. A name that the flag set does not hold is left out, a flag set that
// is not there has no flag.
func TestEvaluator_EachFlagState(t *testing.T) {
	t.Parallel()

	run := preTagRuntime(t)
	set := run.FlagSets["a"]
	eval := flagruntime.NewEvaluator(newService(t), nil)
	evalCtx := ffcontext.NewEvaluationContextBuilder("user-1").AddCustom("tier", "vip").Build()

	every := make([]string, 0, len(set.Flags))
	for key := range set.Flags {
		every = append(every, key)
	}

	tests := []struct {
		set        *flagruntime.FlagSet
		name       string
		keys       []string
		wantKeys   []string
		wantExpect []int
	}{
		{name: "every flag", set: set, wantKeys: sortedStrings(every), wantExpect: []int{len(every)}},
		{
			name: "a list in order", set: set, keys: []string{plainFlagName, staticFlagName},
			wantKeys: []string{plainFlagName, staticFlagName}, wantExpect: []int{2},
		},
		{
			name: "a list out of order", set: set, keys: []string{staticFlagName, plainFlagName, dynFlagName},
			wantKeys: []string{dynFlagName, plainFlagName, staticFlagName}, wantExpect: []int{3},
		},
		{
			name: "a list with a duplicate", set: set, keys: []string{staticFlagName, plainFlagName, staticFlagName},
			wantKeys: []string{plainFlagName, staticFlagName}, wantExpect: []int{2},
		},
		{
			name: "a list in order with a duplicate", set: set, keys: []string{plainFlagName, plainFlagName},
			wantKeys: []string{plainFlagName}, wantExpect: []int{1},
		},
		{
			name: "a name that the flag set does not hold", set: set, keys: []string{missingFlag, plainFlagName},
			wantKeys: []string{plainFlagName}, wantExpect: []int{2},
		},
		{name: "only unknown names", set: set, keys: []string{missingFlag}, wantExpect: []int{1}},
		{
			// a request can name any number of flags that do not exist: the room is never more than the flags of the set
			name: "a long list of unknown names and one flag", set: set,
			keys:     unknownNames(len(every)*50, plainFlagName),
			wantKeys: []string{plainFlagName}, wantExpect: []int{len(every)},
		},
		{name: "no flag set", set: nil, keys: []string{plainFlagName}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got stateCollector

			eval.EachFlagState(t.Context(), tt.set, evalCtx, tt.keys, &got)
			assert.Equal(t, tt.wantKeys, got.keys, "the keys, in order")
			assert.Equal(t, tt.wantExpect, got.expect, "the room that was announced, once")

			if tt.set == nil {
				return
			}

			all := eval.GetFlagStates(t.Context(), tt.set, evalCtx, tt.keys)
			want := all.GetFlags()
			assert.Len(t, got.states, len(want))

			for key, state := range want {
				visited, ok := got.states[key]
				require.True(t, ok, key)
				assert.Equal(t, state.Value, visited.Value, key)
				assert.Equal(t, state.Reason, visited.Reason, key)
				assert.Equal(t, state.VariationType, visited.VariationType, key)
				assert.Equal(t, state.ErrorCode, visited.ErrorCode, key)
				assert.Equal(t, state.Metadata, visited.Metadata, key)
			}
		})
	}
}
