package flagruntime_test

import (
	"context"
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
	)

	shapes := []struct{ name, scalar string }{
		{name: "single-line", scalar: "'" + member + "'"},
		{name: "literal-strip", scalar: "|-\n        " + plan + " or\n        " + member},
		{name: "literal-keep-newline", scalar: "|\n        " + member},
		{name: "folded-keep-newline", scalar: ">\n        " + member},
		{name: "folded-lines", scalar: ">\n        " + plan + " or\n        " + member},
		{name: "folded-strip", scalar: ">-\n        " + plan + " or\n        " + member},
		{name: "folded-more-indented", scalar: ">\n        " + plan + " or\n          " + member},
		{name: "and", scalar: "|-\n        " + plan + "\n        and " + member},
		{name: "or", scalar: "|-\n        " + plan + "\n        or " + member},
		{name: "nested", scalar: "|-\n        (\n          " + plan + " and (\n            " + member +
			"\n          )\n        ) or not (targetingKey pr)"},
		{name: "term-split", scalar: "|-\n        targetingKey in\n        segment(\"small\")"},
		{name: "space-before-newline", scalar: `"plan eq \"pro\" or \ntargetingKey in segment(\"small\")"`},
		{name: "crlf", scalar: `"plan eq \"pro\"\r\nor targetingKey in segment(\"small\")\r\n"`},
		{name: "leading-newline", scalar: `"\ntargetingKey in segment(\"small\")"`},
		{name: "tab-indented", scalar: `"\ttargetingKey in segment(\"small\")"`},
		{name: "quoted-value-over-lines", scalar: "|-\n        note eq \"two\n        words\" or " + member},
		{name: "several-rules", scalar: "|-\n        " + member + "\n      variation: on\n    - name: second\n" +
			"      query: |\n        " + plan + " or\n        " + member},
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
		"inside":  ffcontext.NewEvaluationContext("alice"),
		"outside": ffcontext.NewEvaluationContext("mallory"),
		"pro":     ffcontext.NewEvaluationContextBuilder("mallory").AddCustom("plan", "pro").Build(),
		"both":    ffcontext.NewEvaluationContextBuilder("alice").AddCustom("plan", "pro").Build(),
		"note":    ffcontext.NewEvaluationContextBuilder("mallory").AddCustom("note", "two words").Build(),
	}

	names := append(make([]string, 0, len(shapes)+1), "scheduled")
	for _, shape := range shapes {
		names = append(names, shape.name)
	}

	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			flag := served.Flags[name]
			require.NotNil(t, flag, "the flag is served")
			assert.Nil(t, flag.GetMetadata()[flagdef.MetadataInProcessRefused], "the flag is not refused")

			for who, evalCtx := range contexts {
				want, err := eval.BoolVariationDetails(context.Background(), set, name, evalCtx, false)
				require.NoError(t, err)

				got, details := flag.Value(name, evalCtx, flagdef.Context{Service: svc, DefaultSdkValue: false})

				assert.Equal(t, want.Value, got, "context %s: served %v, reason %s, refused: %v",
					who, flag.GetRules(), details.Reason, flag.GetMetadata()[flagdef.MetadataInProcessRefused])
			}
		})
	}
}
