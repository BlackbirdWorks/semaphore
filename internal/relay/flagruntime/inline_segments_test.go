package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const memberFlag = "member-flag"

// wantMembers is the term that replaces the segment of the members alice, bob and 42.
const wantMembers = `(targetingKey in ["42","alice","bob"] or (targetingKey eq 42 and not (targetingKey gt 42.0) and ` +
	`not (targetingKey lt 42.0)))`

const inlineFlagsYAML = `
member-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("small")', variation: on}
  defaultRule: {name: default, variation: off}
two-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: both, query: 'targetingKey in segment("small") and not (targetingKey in segment("empty"))', variation: on}
  defaultRule: {name: default, variation: off}
big-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("many")', variation: on}
  defaultRule: {name: default, variation: off}
long-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("long")', variation: on}
  defaultRule: {name: default, variation: off}
quote-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("quoted")', variation: on}
  defaultRule: {name: default, variation: off}
store-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
`

func inlineSegments(members string) string {
	return segHeader + "  - name: small\n    members: [" + members + "]\n" +
		"  - name: empty\n    members: []\n" +
		"  - name: many\n    members: [a, b, c, d]\n" + // one above the bound of 3 ids
		"  - name: long\n    members: [aaaaaaaaaaaaaaaaaaaaaaaaa]\n" + // above the bound of 20 bytes
		"  - name: quoted\n    members: ['say \"hi\"']\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
}

func inlineRuntime(t *testing.T, members string, opts flagruntime.BuilderOptions) *flagruntime.FlagSet {
	t.Helper()

	run := buildAndCommit(t, flagruntime.NewBuilder(newService(t), opts), content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(inlineFlagsYAML)),
		segObject: segObj(inlineSegments(members)),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime

	return run.FlagSets["a"]
}

// A flag whose segments are static and within the bounds is served with the members written in its rules; one above a
// bound, with a member that cannot be written, or with a segment in a store keeps the refused form, and the reason
// says what stops it.
func TestFlagSet_InProcess_Inlining(t *testing.T) {
	t.Parallel()

	set := inlineRuntime(t, `alice, bob, "42"`, flagruntime.BuilderOptions{
		MaxInlinedSegmentIDs: 3, MaxInlinedSegmentBytes: 20,
	})

	tests := []struct {
		flag        string
		wantQuery   string
		wantReasons []string
	}{
		{flag: memberFlag, wantQuery: wantMembers},
		{flag: "two-flag", wantQuery: wantMembers + ` and not ((targetingKey pr and not (targetingKey pr)))`},
		{flag: "big-flag", wantReasons: []string{"a segment has 4 ids, the bound is 3", "evaluate it on the relay"}},
		{flag: "long-flag", wantReasons: []string{"a segment has 25 bytes of ids, the bound is 20"}},
		{flag: "quote-flag", wantReasons: []string{"a member holds a quote, a backslash"}},
		{flag: "store-flag", wantReasons: []string{flagdef.LookupSegmentRefusal}},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			inlined, refusal := set.InProcess(tt.flag)

			if tt.wantQuery != "" {
				require.NotNil(t, inlined)
				assert.Empty(t, refusal)
				assert.Equal(t, tt.wantQuery, *inlined.GetRules()[0].Query)

				return
			}

			assert.Nil(t, inlined)

			for _, fragment := range tt.wantReasons {
				assert.Contains(t, refusal, fragment)
			}

			assert.NotContains(t, refusal, "alice", "the reason names no member")
		})
	}
}

// The bounds are inclusive: a segment at the bound is inlined, one over is refused.
func TestFlagSet_InProcess_BoundIsInclusive(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name      string
		ids       int
		wantInlin bool
	}{{name: "at the bound", ids: 4, wantInlin: true}, {name: "one over", ids: 3}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := inlineRuntime(t, "alice", flagruntime.BuilderOptions{MaxInlinedSegmentIDs: tt.ids})
			inlined, _ := set.InProcess("big-flag")
			assert.Equal(t, tt.wantInlin, inlined != nil)
		})
	}
}

// The tag of the configuration answer follows the members of an inlined segment, and not a member that is left out of
// the answer.
func TestEvaluator_ConfigTag_FollowsInlinedMembers(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)
	tag := func(members string) uint64 {
		got, ok := eval.ConfigTag(inlineRuntime(t, members, flagruntime.BuilderOptions{}), []string{memberFlag})
		require.True(t, ok)

		return got
	}

	same := tag("alice, bob")
	assert.Equal(t, same, tag("alice, bob"))
	assert.NotEqual(t, tag("alice, bob"), tag("alice, bob, carol"))
	assert.NotEqual(t, tag("alice, bob"), tag("alice"))

	body := func(members string) string {
		out, _, ok := eval.ConfigBody(inlineRuntime(t, members, flagruntime.BuilderOptions{}), []string{memberFlag})
		require.True(t, ok)

		return string(out)
	}

	assert.Contains(t, body("alice, carol"), "carol")
	assert.NotContains(t, body("alice"), "carol")
}
