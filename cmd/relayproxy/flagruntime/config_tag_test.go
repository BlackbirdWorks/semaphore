package flagruntime_test

import (
	"encoding/json"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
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
			controlplane.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
			},
			controlplane.FlagSet{Name: bareSetName, Sources: src("f1"), APIKeys: []string{keyB}},
			controlplane.FlagSet{Name: cleanSetName, Sources: src("f2"), APIKeys: []string{keyC}},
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
	})
	otherEnrichment := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{regionKey: "us"},
	})
	envA := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment: "prod", EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "A"},
	})
	envB := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment: "prod", EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "B"},
	})
	noEnvA := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "A"},
	})
	noEnvB := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "B"},
	})
	otherEnvA := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		Environment: "staging", EvaluationContextEnrichment: map[string]any{enrichmentEnvKey: "A"},
	})
	unhashable := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{"fn": func() {}},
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

			body, err := json.Marshal(change)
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
		{name: "no flag set", set: nil, wantEmpty: true},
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

			want, err := json.Marshal(change)
			require.NoError(t, err)

			assert.Equal(t, string(want)+"\n", string(first), "the document and its final newline")

			tag, err := tt.set.ChangeTag(func(body []byte) string { return string(body) })
			require.NoError(t, err)

			assert.Equal(t, string(first), tag, "the tag is made of the bytes that are stored")
		})
	}
}
