package flagruntime_test

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"maps"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	extraConfigFlagYAML = "extra-flag:\n  variations: {on: true, off: false}\n" +
		"  defaultRule: {name: default, variation: on}\n"
	cleanFlagName = "clean-flag"
	// enrichmentEnvKey is the enrichment key that the environment of the evaluator overwrites.
	enrichmentEnvKey = "env"
)

// configRuntime is the runtime of the pre-tag tests with the flags of the flag set "a" and of the flag set "clean"
// that the caller gives.
func configRuntime(t *testing.T, aFlags, cleanFlags string) *flagruntime.Runtime {
	t.Helper()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	return buildAndCommit(t, builder, content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(aFlags)),
		"f2":      obj(flagruntime.KindFlags, []byte(cleanFlags)),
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

// ConfigTag hashes what the answer of the configuration endpoint holds: the flags it lists, each with its encoding
// and the segments its rules use, and the enrichment. It follows each of them, and nothing the answer does not hold.
func TestEvaluator_ConfigTag(t *testing.T) {
	t.Parallel()

	base := configRuntime(t, useFlagsYAML+preTagExtraFlagYAML, cleanFlagYAML)
	rebuilt := configRuntime(t, useFlagsYAML+preTagExtraFlagYAML, cleanFlagYAML)
	addedFlag := configRuntime(t, useFlagsYAML+preTagExtraFlagYAML+extraConfigFlagYAML, cleanFlagYAML)
	editedClean := configRuntime(t, useFlagsYAML+preTagExtraFlagYAML, preTagEditedFlagYAML)

	plain := flagruntime.NewEvaluator(newService(t), nil)
	enriched := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "eu"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	sameEnrichment := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "eu"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	otherEnrichment := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "us"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	envA := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment: "prod", EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "A"},
		FlagSetEnrichment:        nil,
		TrackEvent:               nil,
		DisableSemaphoreMetadata: false,
	})
	envB := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment: "prod", EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "B"},
		FlagSetEnrichment:        nil,
		TrackEvent:               nil,
		DisableSemaphoreMetadata: false,
	})
	noEnvA := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "A"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	noEnvB := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "B"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})
	otherEnvA := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment: "staging", EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "A"},
		FlagSetEnrichment:        nil,
		TrackEvent:               nil,
		DisableSemaphoreMetadata: false,
	})
	unhashable := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{"fn": func() {}},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})

	type tagged struct {
		eval *flagruntime.Evaluator
		set  *flagruntime.FlagSet
		keys []string
	}

	list := []string{plainFlagName, staticFlagName}

	tests := []struct {
		name      string
		left      tagged
		right     tagged
		wantEqual bool
	}{
		{
			name: "the same request twice", wantEqual: true,
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: plain, set: base.FlagSets["a"], keys: list},
		},
		{
			name: "every flag twice (the second answer is the stored one)", wantEqual: true,
			left:  tagged{eval: plain, set: base.FlagSets["a"]},
			right: tagged{eval: plain, set: base.FlagSets["a"]},
		},
		{
			name:      "every flag and the same flags listed in order",
			wantEqual: true,
			left:      tagged{eval: plain, set: base.FlagSets["a"]},
			right: tagged{
				eval: plain,
				set:  base.FlagSets["a"],
				keys: slices.Sorted(maps.Keys(base.FlagSets["a"].Flags)),
			},
		},
		{
			name: "every flag with another evaluator that shows the same enrichment", wantEqual: true,
			left:  tagged{eval: enriched, set: base.FlagSets["a"]},
			right: tagged{eval: sameEnrichment, set: base.FlagSets["a"]},
		},
		{
			name:  "every flag with another enrichment, after the first tag was stored",
			left:  tagged{eval: plain, set: base.FlagSets["a"]},
			right: tagged{eval: enriched, set: base.FlagSets["a"]},
		},
		{
			name: "a rebuild of the same content", wantEqual: true,
			left:  tagged{eval: plain, set: base.FlagSets["a"]},
			right: tagged{eval: plain, set: rebuilt.FlagSets["a"]},
		},
		{
			name: "a flag set that holds the same flags under another name", wantEqual: true,
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: []string{plainFlagName}},
			right: tagged{eval: plain, set: base.FlagSets[bareSetName], keys: []string{plainFlagName}},
		},
		{
			name: "a name that the flag set does not hold is not in the answer", wantEqual: true,
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: plain, set: base.FlagSets["a"], keys: append([]string{missingFlag}, list...)},
		},
		{
			name: "a flag that is not listed was added", wantEqual: true,
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: plain, set: addedFlag.FlagSets["a"], keys: list},
		},
		{
			name:  "a flag was added to the answer of every flag",
			left:  tagged{eval: plain, set: base.FlagSets["a"]},
			right: tagged{eval: plain, set: addedFlag.FlagSets["a"]},
		},
		{
			name:  "a listed flag was edited",
			left:  tagged{eval: plain, set: base.FlagSets[cleanSetName], keys: []string{cleanFlagName}},
			right: tagged{eval: plain, set: editedClean.FlagSets[cleanSetName], keys: []string{cleanFlagName}},
		},
		{
			name:  "another list",
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: []string{plainFlagName}},
			right: tagged{eval: plain, set: base.FlagSets["a"], keys: list},
		},
		{
			name:  "a list and every flag",
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: plain, set: base.FlagSets["a"]},
		},
		{
			name:  "a flag set with other flags",
			left:  tagged{eval: plain, set: base.FlagSets["a"]},
			right: tagged{eval: plain, set: base.FlagSets[cleanSetName]},
		},
		{
			name:  "a flag whose segment the flag set cannot resolve",
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: []string{staticFlagName}},
			right: tagged{eval: plain, set: base.FlagSets[bareSetName], keys: []string{staticFlagName}},
		},
		{
			name:  "an enrichment",
			left:  tagged{eval: plain, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: enriched, set: base.FlagSets["a"], keys: list},
		},
		{
			name:  "another enrichment",
			left:  tagged{eval: enriched, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: otherEnrichment, set: base.FlagSets["a"], keys: list},
		},
		{
			name:  "enrichments that differ only in their env key, with an environment set",
			left:  tagged{eval: envA, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: envB, set: base.FlagSets["a"], keys: list},
		},
		{
			name:  "enrichments that differ only in their env key, without an environment",
			left:  tagged{eval: noEnvA, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: noEnvB, set: base.FlagSets["a"], keys: list},
		},
		{
			name: "the environment is not in the body", wantEqual: true,
			left:  tagged{eval: envA, set: base.FlagSets["a"], keys: list},
			right: tagged{eval: otherEnvA, set: base.FlagSets["a"], keys: list},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			left, leftOK := tt.left.eval.ConfigTag(tt.left.set, tt.left.keys)
			right, rightOK := tt.right.eval.ConfigTag(tt.right.set, tt.right.keys)

			require.True(t, leftOK)
			require.True(t, rightOK)
			assert.Equal(t, tt.wantEqual, left == right)
		})
	}

	_, ok := unhashable.ConfigTag(base.FlagSets["a"], list)
	assert.False(t, ok, "an enrichment that has no JSON form")

	_, ok = plain.ConfigTag(nil, list)
	assert.False(t, ok, "no flag set")
}

// ChangeTag tags the body of the flag change answer once for the flag set, whoever asks, and it is the tag of the bytes
// that the endpoint writes. A nil flag set has no tag.
func TestFlagSet_ChangeTag(t *testing.T) {
	t.Parallel()

	run := preTagRuntime(t)

	tests := []struct {
		set       *flagruntime.FlagSet
		name      string
		wantEmpty bool
		wantCalls int64
	}{
		{name: "a flag set with segments", set: run.FlagSets["a"], wantCalls: 1},
		{name: "a flag set of one flag", set: run.FlagSets[cleanSetName], wantCalls: 1},
		{name: "no flag set", set: nil, wantEmpty: true, wantCalls: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int64

			tagOf := func(body []byte) string {
				calls.Add(1)

				return strconv.Itoa(len(body)) + ":" + string(body)
			}

			first, err := tt.set.ChangeTag(tagOf)
			require.NoError(t, err)

			second, err := tt.set.ChangeTag(tagOf)
			require.NoError(t, err)

			assert.Equal(t, first, second)
			assert.Equal(t, tt.wantCalls, calls.Load(), "the body is tagged once for the flag set")
			assert.Equal(t, tt.wantEmpty, first == "")

			if tt.wantEmpty {
				return
			}

			change, err := tt.set.Change()
			require.NoError(t, err)

			body, err := jsonv2.Marshal(change, jsonkit.Wire())
			require.NoError(t, err)

			wantBody := string(body) + "\n"
			assert.Equal(
				t,
				strconv.Itoa(len(wantBody))+":"+wantBody,
				first,
				"the bytes of the document and its final newline",
			)
		})
	}
}

// ChangeBody is the document that the flag change endpoint writes and that its tag is made from: the JSON of the
// answer and a final newline, encoded once for the flag set, and the same bytes (not a copy) for every caller. A nil
// flag set has no body.
func TestFlagSet_ChangeBody(t *testing.T) {
	t.Parallel()

	run := preTagRuntime(t)

	tests := []struct {
		set       *flagruntime.FlagSet
		name      string
		wantEmpty bool
	}{
		{name: "a flag set with segments", set: run.FlagSets["a"]},
		{name: "a flag set of one flag", set: run.FlagSets[cleanSetName]},
		{name: "a nil flag set", set: nil, wantEmpty: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first, err := tt.set.ChangeBody()
			require.NoError(t, err)

			second, err := tt.set.ChangeBody()
			require.NoError(t, err)

			assert.Equal(t, tt.wantEmpty, first == nil)

			if tt.wantEmpty {
				return
			}

			assert.Same(t, &first[0], &second[0], "the bytes are encoded once")

			change, err := tt.set.Change()
			require.NoError(t, err)

			want, err := jsonv2.Marshal(change, jsonkit.Wire())
			require.NoError(t, err)

			assert.Equal(t, string(want)+"\n", string(first), "the document and its final newline")

			tag, err := tt.set.ChangeTag(func(body []byte) string { return string(body) })
			require.NoError(t, err)

			assert.Equal(t, string(first), tag, "the tag is made of the bytes that are stored")
		})
	}
}

// servedMembers is the members of a flag as the configuration route shows them, before the fields it adds: a flag that
// uses segments (names) is refused for an in-process provider.
func servedMembers(tb testing.TB, set *flagruntime.FlagSet, key string, names []string) map[string]jsontext.Value {
	tb.Helper()

	expected := set.Flags[key]
	if len(names) > 0 {
		expected = expected.RefusedInProcess(set.SegmentKind(key).Refusal())
	}

	want, err := jsonv2.Marshal(expected, jsonkit.Wire())
	require.NoError(tb, err)

	var members map[string]jsontext.Value

	require.NoError(tb, jsonv2.Unmarshal(want, &members, jsonkit.Lenient()))

	return members
}

// ConfigBody assembles the configuration answer from the encodings that the flag set made of its flags: the flags that
// are listed and that the flag set holds, in key order, each with the default of trackEvents and the segments its rules
// use, then the shown enrichment. It reports false for a flag set that is not there and for an enrichment that has no
// JSON form.
func TestEvaluator_ConfigBody(t *testing.T) {
	t.Parallel()

	run := configRuntime(t, useFlagsYAML+preTagExtraFlagYAML, cleanFlagYAML)
	set := run.FlagSets["a"]
	clean := run.FlagSets[cleanSetName]

	plain := flagruntime.NewEvaluator(newService(t), nil)
	enriched := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment: prodEnv, EvaluationContextEnrichment: map[string]any{regionKey: "eu", enrichmentEnvKey: "A<"},
		FlagSetEnrichment:        nil,
		TrackEvent:               nil,
		DisableSemaphoreMetadata: false,
	})
	unencodable := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{"fn": func() {}},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})

	type answer struct {
		Flags      map[string]jsontext.Value `json:"flags"`
		Enrichment map[string]any            `json:"evaluationContextEnrichment"`
	}

	tests := []struct {
		wantEnrichment map[string]any
		eval           *flagruntime.Evaluator
		set            *flagruntime.FlagSet
		name           string
		keys           []string
		wantFlags      []string
		wantSegments   int
		wantBuilt      bool
	}{
		{
			name: "every flag", eval: plain, set: set, wantBuilt: true,
			wantFlags: slices.Sorted(maps.Keys(set.Flags)), wantSegments: 4,
		},
		{
			name: "a list in any order with a repeat and an unknown name", eval: plain, set: set, wantBuilt: true,
			keys:      []string{staticFlagName, missingFlag, plainFlagName, staticFlagName},
			wantFlags: []string{plainFlagName, staticFlagName}, wantSegments: 1,
		},
		{
			name: "names the flag set does not hold", eval: plain, set: set, wantBuilt: true,
			keys: []string{missingFlag}, wantFlags: []string{},
		},
		{
			name: "a flag set with no segments", eval: plain, set: clean, wantBuilt: true,
			wantFlags: slices.Sorted(maps.Keys(clean.Flags)),
		},
		{
			name: "the shown enrichment, not the environment", eval: enriched, set: clean, wantBuilt: true,
			wantFlags:      slices.Sorted(maps.Keys(clean.Flags)),
			wantEnrichment: map[string]any{regionKey: "eu", enrichmentEnvKey: "A<"},
		},
		{name: "an enrichment with no JSON form", eval: unencodable, set: set},
		{name: "a flag set that is not there", eval: plain, set: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body, listed, built := tt.eval.ConfigBody(tt.set, tt.keys)
			assert.Equal(t, tt.wantBuilt, built)

			if !tt.wantBuilt {
				assert.Nil(t, body)

				return
			}

			assert.Equal(t, len(tt.wantFlags), listed)
			assert.Equal(t, byte('\n'), body[len(body)-1], "the final newline of the encoder")

			var got answer

			require.NoError(t, jsonv2.Unmarshal(body, &got, jsonkit.Lenient()))
			assert.ElementsMatch(t, tt.wantFlags, slices.Collect(maps.Keys(got.Flags)))
			assert.Equal(t, tt.wantEnrichment, got.Enrichment)

			withSegments := 0

			for key, raw := range got.Flags {
				names, _ := tt.set.SegmentUse(key)

				plainFlag := servedMembers(t, tt.set, key, names)

				var shown map[string]jsontext.Value

				require.NoError(t, jsonv2.Unmarshal(raw, &shown, jsonkit.Lenient()))

				assert.Contains(t, shown, "trackEvents", key)

				assert.Equal(t, len(names) > 0, shown["segments"] != nil, key)

				if len(names) > 0 {
					withSegments++
				}

				for member, value := range plainFlag {
					assert.JSONEq(t, string(value), string(shown[member]), "%s: %s", key, member)
				}
			}

			assert.Equal(t, tt.wantSegments, withSegments, "the flags that name segments")

			again, _, _ := tt.eval.ConfigBody(tt.set, tt.keys)
			assert.Equal(t, string(body), string(again), "the same bytes for the same request")

			if len(body) > 0 && len(tt.keys) > 0 {
				body[0] = 'X'

				changed, _, _ := tt.eval.ConfigBody(tt.set, tt.keys)
				assert.Equal(t, byte('{'), changed[0], "the caller owns the slice of a list of keys")
			}
		})
	}
}

// The body that lists every flag is made once for a flag set and an enrichment: the same slice answers the next
// request, another enrichment gets its own body, and another flag set never shares it.
func TestEvaluator_ConfigBodyOfEveryFlagIsMadeOnce(t *testing.T) {
	t.Parallel()

	run := configRuntime(t, useFlagsYAML+preTagExtraFlagYAML, cleanFlagYAML)
	set := run.FlagSets["a"]
	clean := run.FlagSets[cleanSetName]

	plain := flagruntime.NewEvaluator(newService(t), nil)
	enriched := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "eu"},
		FlagSetEnrichment:           nil,
		TrackEvent:                  nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})

	first, _, built := plain.ConfigBody(set, nil)
	require.True(t, built)

	second, _, _ := plain.ConfigBody(set, nil)
	assert.Same(t, &first[0], &second[0], "the next request gets the stored body")

	other, _, _ := plain.ConfigBody(clean, nil)
	assert.NotSame(t, &first[0], &other[0], "a flag set has its own body")

	shown, _, _ := enriched.ConfigBody(clean, nil)
	assert.Contains(t, string(shown), regionKey)
	assert.NotContains(t, string(other), regionKey)

	again, _, _ := plain.ConfigBody(clean, nil)
	assert.Equal(t, string(other), string(again), "the enrichment of another evaluator did not leak into the body")
}
