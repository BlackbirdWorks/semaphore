package flagruntime_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// shapeFlag is a flag whose only rule has the query given as a YAML scalar: the text after "query:", with its lines.
func shapeFlag(name, scalar string) string {
	return name + ":\n  variations: {on: true, off: false}\n  targeting:\n    - name: shape\n" +
		"      query: " + scalar + "\n      variation: on\n  defaultRule: {name: default, variation: off}\n"
}

// The configuration served to an in-process provider answers as the relay answers, whatever the lines of the query:
// the served flag is evaluated with no segment catalog, the stored flag by the relay.
func TestEvaluator_ConfigBody_EqualsTheRelayAnswer(t *testing.T) {
	t.Parallel()

	const (
		member = `targetingKey in segment("small")`
		plan   = `plan eq "pro"`

		inside    = "member"
		proMember = "member on the pro plan"
	)

	// want lists the contexts for which the flag is on.
	var (
		alice = []string{inside, proMember}
		anyOf = []string{inside, "pro", proMember}
	)

	shapes := []struct {
		name, scalar string
		want         []string
	}{
		{name: "single-line", scalar: "'" + member + "'", want: alice},
		{name: "literal-strip", scalar: "|-\n        " + plan + " or\n        " + member, want: anyOf},
		{name: "literal-keep-newline", scalar: "|\n        " + member, want: alice},
		{name: "folded-keep-newline", scalar: ">\n        " + member, want: alice},
		{name: "folded-lines", scalar: ">\n        " + plan + " or\n        " + member, want: anyOf},
		{name: "folded-strip", scalar: ">-\n        " + plan + " or\n        " + member, want: anyOf},
		{name: "folded-more-indented", scalar: ">\n        " + plan + " or\n          " + member, want: anyOf},
		{name: "and", scalar: "|-\n        " + plan + "\n        and " + member, want: []string{proMember}},
		{name: "or", scalar: "|-\n        " + plan + "\n        or " + member, want: anyOf},
		{name: "nested", scalar: "|-\n        (\n          " + plan + " and (\n            " + member +
			"\n          )\n        ) or not (targetingKey pr)", want: []string{proMember}},
		{name: "term-split", scalar: "|-\n        targetingKey in\n        segment(\"small\")", want: alice},
		{name: "space-before-newline", scalar: `"plan eq \"pro\" or \ntargetingKey in segment(\"small\")"`,
			want: anyOf},
		{name: "crlf", scalar: `"plan eq \"pro\"\r\nor targetingKey in segment(\"small\")\r\n"`, want: anyOf},
		{name: "leading-newline", scalar: `"\ntargetingKey in segment(\"small\")"`, want: alice},
		{name: "tab-indented", scalar: `"\ttargetingKey in segment(\"small\")"`, want: alice},
		{name: "quoted-value-over-lines", scalar: "|-\n        note eq \"two\n        words\" or " + member,
			want: []string{inside, proMember, "note"}},
		{name: "several-rules", scalar: "|-\n        " + member + "\n      variation: on\n    - name: second\n" +
			"      query: |\n        " + plan + " or\n        " + member, want: anyOf},
	}

	var flags strings.Builder

	for _, shape := range shapes {
		_, _ = flags.WriteString(shapeFlag(shape.name, shape.scalar))
	}

	_, _ = flags.WriteString("scheduled:\n  variations: {on: true, off: false}\n" +
		"  defaultRule: {name: default, variation: off}\n  scheduledRollout:\n    - date: 2000-01-01T00:00:00Z\n" +
		"      targeting:\n        - name: later\n          query: |\n            " + plan + " or\n            " + member +
		"\n          variation: on\n")

	svc := newService(t)
	run := buildAndCommit(t, flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{}), content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(flags.String())),
		segObject: segObj(segHeader + "  - name: small\n    members: [alice, bob]\n"),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime
	set := run.FlagSets["a"]
	eval := flagruntime.NewEvaluator(svc, nil)

	body, _, ok := eval.ConfigBody(set, nil)
	require.True(t, ok)

	var served struct {
		Flags map[string]*flagdef.InternalFlag `json:"flags"`
	}

	require.NoError(t, jsonkit.Unmarshal(body, &served))

	contexts := map[string]ffcontext.EvaluationContext{
		inside:    ffcontext.NewEvaluationContext("alice"),
		"outside": ffcontext.NewEvaluationContext("mallory"),
		"pro":     ffcontext.NewEvaluationContextBuilder("mallory").AddCustom("plan", "pro").Build(),
		proMember: ffcontext.NewEvaluationContextBuilder("alice").AddCustom("plan", "pro").Build(),
		"note":    ffcontext.NewEvaluationContextBuilder("mallory").AddCustom("note", "two words").Build(),
	}

	wants := map[string][]string{"scheduled": anyOf}
	for _, shape := range shapes {
		wants[shape.name] = shape.want
	}

	for name, wantOn := range wants {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			flag := served.Flags[name]
			require.NotNil(t, flag, "the flag is served")
			assert.Nil(t, flag.GetMetadata()[flagdef.MetadataInProcessRefused], "the flag is not refused")

			for who, evalCtx := range contexts {
				relay, err := eval.BoolVariationDetails(context.Background(), set, name, evalCtx, false)
				require.NoError(t, err)

				got, details := flag.Value(name, evalCtx, flagdef.Context{Service: svc, DefaultSdkValue: false})

				assert.Equal(t, slices.Contains(wantOn, who), relay.Value, "the relay answer, context %s", who)
				assert.Equal(t, relay.Value, got, "context %s: served %v, reason %s, refused: %v",
					who, flag.GetRules(), details.Reason, flag.GetMetadata()[flagdef.MetadataInProcessRefused])
			}
		})
	}
}

// The reason of a refused flag, which the configuration answer shows, never holds the text of a rule. Both flags are
// accepted by the relay: it does not validate a disabled rule.
func TestEvaluator_ConfigBody_RefusalHasNoRuleText(t *testing.T) {
	t.Parallel()

	const member = `targetingKey in segment("small")`

	tests := []struct {
		name, scalar, wantReason string
		want                     bool
	}{
		{
			name: "disabled-rule-that-does-not-parse",
			scalar: "'" + member + "'\n      variation: on\n    - name: off\n      disable: true\n" +
				"      query: 'targetingKey eq \"user-4711\" or " + member + " and'",
			want:       true,
			wantReason: "rule 1 is not accepted by the query language",
		},
		{
			name:       "carriage-return-in-a-quoted-value",
			scalar:     `"note eq \"two\rwords\" or targetingKey in segment(\"small\")"`,
			want:       true,
			wantReason: "rule 0 holds a line end in a quoted value",
		},
	}

	var flags strings.Builder

	for _, tt := range tests {
		_, _ = flags.WriteString(shapeFlag(tt.name, tt.scalar))
	}

	svc := newService(t)
	run := buildAndCommit(t, flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{}), content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(flags.String())),
		segObject: segObj(segHeader + "  - name: small\n    members: [alice]\n"),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime
	set := run.FlagSets["a"]
	eval := flagruntime.NewEvaluator(svc, nil)

	body, _, ok := eval.ConfigBody(set, nil)
	require.True(t, ok)

	var served struct {
		Flags map[string]*flagdef.InternalFlag `json:"flags"`
	}

	require.NoError(t, jsonkit.Unmarshal(body, &served))

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := eval.BoolVariationDetails(
				context.Background(), set, tt.name, ffcontext.NewEvaluationContext("alice"), false)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Value, "the relay accepts the flag and evaluates it")

			flag := served.Flags[tt.name]
			require.NotNil(t, flag, "the flag is served")
			assert.Equal(t, flagdef.InlineRefusalPrefix+"a segment cannot be written into the rules: "+
				tt.wantReason+"; evaluate it on the relay", flag.GetMetadata()[flagdef.MetadataInProcessRefused])
			assert.NotContains(t, string(body), "user-4711")
		})
	}
}
