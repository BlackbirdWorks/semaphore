package flagruntime_test

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// definitionFlag is the flag "f" of these tests as a flags file: the parts are the lines of its fields, indented by
// two spaces. The rows of a table share it, and change one part.
// stepNotApplied is the name of the rows of a field that a scheduled step does not apply.
const stepNotApplied = "the step does not apply it"

func definitionFlag(parts ...string) []byte {
	return []byte("f:\n" + strings.Join(parts, "\n") + "\n")
}

const (
	partVars     = "  variations: {a: 1, b: 2}"
	partDefault  = "  defaultRule: {variation: a}"
	proRuleQuery = `plan eq "pro"`
	freeQuery    = `plan eq "free"`
	jsonProQuery = `{"==": [{"var": "plan"}, "pro"]}`
	jsonFreeQry  = `{"==": [{"var": "plan"}, "free"]}`
	stepDate     = "2030-01-01T12:00:00Z"
)

// ruleLines is a targeting list with the given rules: a rule is the lines of its fields, without indentation.
func ruleLines(rules ...string) string {
	var out strings.Builder

	_, _ = out.WriteString("  targeting:\n")

	for _, rule := range rules {
		for i, line := range strings.Split(rule, "\n") {
			prefix := "      "
			if i == 0 {
				prefix = "    - "
			}

			_, _ = out.WriteString(prefix + line + "\n")
		}
	}

	return strings.TrimSuffix(out.String(), "\n")
}

func queryRule(name, query, variation string) string {
	return fmt.Sprintf("name: %s\nquery: '%s'\nvariation: %s", name, query, variation)
}

// stepLines is a scheduledRollout list with the given steps: a step is the lines of its fields, without indentation.
func stepLines(steps ...string) string {
	var out strings.Builder

	_, _ = out.WriteString("  scheduledRollout:\n")

	for _, step := range steps {
		for i, line := range strings.Split(step, "\n") {
			prefix := "      "
			if i == 0 {
				prefix = "    - "
			}

			_, _ = out.WriteString(prefix + line + "\n")
		}
	}

	return strings.TrimSuffix(out.String(), "\n")
}

// definitionRow is a flag before and after a reload that changes one thing of it.
type definitionRow struct {
	// check reads what the reload served: the flag of the new definition, never the running one.
	check func(a *assert.Assertions, svc *flagdef.Service, served *flagdef.InternalFlag)
	// field is the field of the type that the row changes ("Type.Field"), empty for a row that changes a case of one.
	field string
	name  string
	old   []byte
	next  []byte
}

func firstRule(f *flagdef.InternalFlag) *flagdef.Rule { return &(*f.Rules)[0] }

func variantFor(svc *flagdef.Service, served *flagdef.InternalFlag, plan string) string {
	ctx := ffcontext.NewEvaluationContextBuilder("user").AddCustom("plan", plan).Build()
	_, details := served.Value("f", ctx, flagdef.Context{Service: svc})

	return details.Variant
}

// longQuery is a nikunjy query of more than 1024 bytes that matches the plan.
func longQuery(plan string) string {
	var out strings.Builder

	for i := range 80 {
		fmt.Fprintf(&out, `plan eq "other-%d" or `, i)
	}

	return out.String() + `plan eq "` + plan + `"`
}

func reloadRows() []definitionRow {
	step := func(body string) string { return "date: " + stepDate + "\n" + body }

	rule := func(fields string) []byte {
		return definitionFlag(partVars, partDefault, ruleLines("name: r\n"+fields))
	}

	return []definitionRow{
		{
			field: "InternalFlag.Variations", name: "a value of a variation",
			old:  definitionFlag(partVars, partDefault),
			next: definitionFlag("  variations: {a: 5, b: 2}", partDefault),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.EqualValues(5, f.GetVariationValue("a"))
			},
		},
		{
			field: "InternalFlag.Rules", name: "a rule is added (the length of the list)",
			old: definitionFlag(partVars, partDefault, ruleLines(queryRule("r", proRuleQuery, "a"))),
			next: definitionFlag(partVars, partDefault,
				ruleLines(queryRule("r", proRuleQuery, "a"), queryRule("s", freeQuery, "b"))),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Len(*f.Rules, 2)
			},
		},
		{
			name: "two rules swapped: the order is behaviour, the first match wins",
			old: definitionFlag(partVars, partDefault,
				ruleLines(queryRule("r", `plan pr`, "a"), queryRule("s", `plan pr`, "b"))),
			next: definitionFlag(partVars, partDefault,
				ruleLines(queryRule("s", `plan pr`, "b"), queryRule("r", `plan pr`, "a"))),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("s", firstRule(f).GetName())
				a.Equal("b", variantFor(svc, f, "pro"), "a context that matches both gets the new first rule")
			},
		},
		{
			field: "InternalFlag.BucketingKey", name: "the bucketing key",
			old:  definitionFlag(partVars, partDefault, "  bucketingKey: user"),
			next: definitionFlag(partVars, partDefault, "  bucketingKey: org"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("org", *f.BucketingKey)
			},
		},
		{
			field: "InternalFlag.DefaultRule", name: "the default rule",
			old:  definitionFlag(partVars, partDefault),
			next: definitionFlag(partVars, "  defaultRule: {variation: b}"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("b", f.GetDefaultRule().GetVariationResult())
			},
		},
		{
			field: "InternalFlag.Experimentation", name: "the start of the experimentation",
			old:  definitionFlag(partVars, partDefault, "  experimentation: {start: 2029-01-01T00:00:00Z}"),
			next: definitionFlag(partVars, partDefault, "  experimentation: {start: 2029-02-01T00:00:00Z}"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal(time.February, f.Experimentation.Start.UTC().Month())
			},
		},
		{
			field: "InternalFlag.Scheduled", name: "a step is added",
			old:  definitionFlag(partVars, partDefault),
			next: definitionFlag(partVars, partDefault, stepLines(step("defaultRule: {variation: b}"))),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Len(*f.Scheduled, 1)
			},
		},
		{
			name: "a second step is added (the length of the list)",
			old:  definitionFlag(partVars, partDefault, stepLines(step("version: s1"))),
			next: definitionFlag(partVars, partDefault, stepLines(step("version: s1"), step("version: s2"))),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Len(*f.Scheduled, 2)
			},
		},
		{
			field: "ScheduledStep.Date", name: "the date of a step",
			old: definitionFlag(partVars, partDefault, stepLines(step("defaultRule: {variation: b}"))),
			next: definitionFlag(partVars, partDefault,
				stepLines("date: 2030-02-02T12:00:00Z\ndefaultRule: {variation: b}")),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal(time.February, (*f.Scheduled)[0].Date.UTC().Month(), "the date moved")
			},
		},
		{
			field: "ScheduledStep.InternalFlag", name: "the version a step sets",
			old:  definitionFlag(partVars, partDefault, stepLines(step("version: s1"))),
			next: definitionFlag(partVars, partDefault, stepLines(step("version: s2"))),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("s2", *(*f.Scheduled)[0].Version)
			},
		},
		{
			name: "two steps swapped: the steps apply in the order of their dates, the same date keeps the order",
			old: definitionFlag(partVars, partDefault,
				stepLines(step("defaultRule: {variation: a}"), step("defaultRule: {variation: b}"))),
			next: definitionFlag(partVars, partDefault,
				stepLines(step("defaultRule: {variation: b}"), step("defaultRule: {variation: a}"))),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("b", (*f.Scheduled)[0].GetDefaultRule().GetVariationResult())
			},
		},
		{
			field: "InternalFlag.TrackEvents", name: "trackEvents",
			old:  definitionFlag(partVars, partDefault, "  trackEvents: false"),
			next: definitionFlag(partVars, partDefault, "  trackEvents: true"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.True(*f.TrackEvents)
			},
		},
		{
			field: "InternalFlag.Disable", name: "disable",
			old:  definitionFlag(partVars, partDefault, "  disable: false"),
			next: definitionFlag(partVars, partDefault, "  disable: true"),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				_, details := f.Value("f", ffcontext.NewEvaluationContext("user"), flagdef.Context{Service: svc})
				a.Equal(flagdef.ReasonDisabled, details.Reason)
			},
		},
		{
			field: "InternalFlag.Version", name: "version",
			old:  definitionFlag(partVars, partDefault, "  version: v1"),
			next: definitionFlag(partVars, partDefault, "  version: v2"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("v2", *f.Version)
			},
		},
		{
			field: "InternalFlag.Metadata", name: "metadata",
			old:  definitionFlag(partVars, partDefault, "  metadata: {owner: team-a}"),
			next: definitionFlag(partVars, partDefault, "  metadata: {owner: team-b}"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("team-b", (*f.Metadata)["owner"])
			},
		},
		{
			field: "InternalFlag.SpanAttributes", name: "span attributes",
			old:  definitionFlag(partVars, partDefault, "  spanAttributes: {requestHeaders: [x-a]}"),
			next: definitionFlag(partVars, partDefault, "  spanAttributes: {requestHeaders: [x-b]}"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal([]string{"x-b"}, f.SpanAttributes.RequestHeaders)
			},
		},
		{
			field: "Rule.Name", name: "the name of a rule",
			old:  definitionFlag(partVars, partDefault, ruleLines(queryRule("r", proRuleQuery, "a"))),
			next: definitionFlag(partVars, partDefault, ruleLines(queryRule("renamed", proRuleQuery, "a"))),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("renamed", firstRule(f).GetName())
				a.Equal("a", variantFor(svc, f, "pro"))
			},
		},
		{
			field: "Rule.Query", name: "a nikunjy query (the hash of a short query is not set)",
			old:  definitionFlag(partVars, partDefault, ruleLines(queryRule("r", proRuleQuery, "b"))),
			next: definitionFlag(partVars, partDefault, ruleLines(queryRule("r", freeQuery, "b"))),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal(freeQuery, firstRule(f).GetQuery())
				a.Equal("b", variantFor(svc, f, "free"))
			},
		},
		{
			name: "a long nikunjy query, which validation gives a key (QueryHash): the text is compared too",
			old:  definitionFlag(partVars, partDefault, ruleLines(queryRule("r", longQuery("pro"), "b"))),
			next: definitionFlag(partVars, partDefault, ruleLines(queryRule("r", longQuery("free"), "b"))),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.NotZero(firstRule(f).QueryHash, "the query is long enough to have a key")
				a.Equal("b", variantFor(svc, f, "free"))
			},
		},
		{
			name: "a JsonLogic query",
			old:  definitionFlag(partVars, partDefault, ruleLines(queryRule("r", jsonProQuery, "b"))),
			next: definitionFlag(partVars, partDefault, ruleLines(queryRule("r", jsonFreeQry, "b"))),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.JSONEq(jsonFreeQry, firstRule(f).GetQuery())
				a.Equal("b", variantFor(svc, f, "free"))
			},
		},
		{
			field: "Rule.VariationResult", name: "the variation of a rule",
			old:  rule("query: '" + proRuleQuery + "'\nvariation: a"),
			next: rule("query: '" + proRuleQuery + "'\nvariation: b"),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("b", variantFor(svc, f, "pro"))
			},
		},
		{
			field: "Rule.Percentages", name: "the percentages of a rule",
			old:  rule("query: '" + proRuleQuery + "'\npercentage: {a: 100, b: 0}"),
			next: rule("query: '" + proRuleQuery + "'\npercentage: {a: 0, b: 100}"),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("b", variantFor(svc, f, "pro"), "every key is in the 100% bucket")
			},
		},
		{
			field: "Rule.ProgressiveRollout", name: "the end of a progressive rollout",
			old: rule(`query: '` + proRuleQuery + `'
progressiveRollout:
  initial: {variation: a, percentage: 0, date: 2020-01-01T00:00:00Z}
  end: {variation: b, percentage: 100, date: 2021-01-01T00:00:00Z}`),
			next: rule(`query: '` + proRuleQuery + `'
progressiveRollout:
  initial: {variation: a, percentage: 0, date: 2020-01-01T00:00:00Z}
  end: {variation: a, percentage: 100, date: 2021-01-01T00:00:00Z}`),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("a", *firstRule(f).ProgressiveRollout.End.Variation)
			},
		},
		{
			field: "Rule.Disable", name: "a rule is disabled",
			old:  rule("query: '" + proRuleQuery + "'\nvariation: b\ndisable: false"),
			next: rule("query: '" + proRuleQuery + "'\nvariation: b\ndisable: true"),
			check: func(a *assert.Assertions, svc *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("a", variantFor(svc, f, "pro"), "the default rule answers")
			},
		},
		{
			field: "Rule.OnError", name: "onError",
			old:  rule("query: '" + proRuleQuery + "'\nvariation: b\nonError: skip"),
			next: rule("query: '" + proRuleQuery + "'\nvariation: b\nonError: match"),
			check: func(a *assert.Assertions, _ *flagdef.Service, f *flagdef.InternalFlag) {
				a.Equal("match", *firstRule(f).OnError)
			},
		},
	}
}

// derivedFields are the fields that a configuration never sets: SameDefinition leaves them out.
func derivedFields() []string {
	return []string{"Rule.QueryHash", "Rule.Resolved", "Rule.plan", "InternalFlag.outcomes"}
}

// everyField lists the fields of the flag, of its rules and of its scheduled steps as "Type.Field".
func everyField() []string {
	var out []string

	for _, typ := range []reflect.Type{
		reflect.TypeFor[flagdef.InternalFlag](), reflect.TypeFor[flagdef.Rule](), reflect.TypeFor[flagdef.ScheduledStep](),
	} {
		for field := range typ.Fields() {
			name := typ.Name() + "." + field.Name
			if !slices.Contains(derivedFields(), name) {
				out = append(out, name)
			}
		}
	}

	slices.Sort(out)

	return out
}

// A reload that changes only one field of a flag serves the new flag: the running flag is kept only when nothing a
// configuration sets differs. A row for every field of the types, which a field that is added without a row fails.
func TestBuilder_ReloadServesTheChangedField(t *testing.T) {
	t.Parallel()

	rows := reloadRows()

	covered := make([]string, 0, len(rows))

	for _, row := range rows {
		if row.field != "" {
			covered = append(covered, row.field)
		}
	}

	slices.Sort(covered)
	assert.Equal(t, everyField(), covered, "a row for every field of the flag, of its rules and of its steps")

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			svc := newService(t)
			b := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
			sets := setsObj(t, fset("a", src("f"), keyA))

			first := buildAndCommit(t, b, content(1, objs{"f": obj(flagruntime.KindFlags, row.old), setsName: sets}))
			oldFlag, ok := first.Runtime.FlagSets["a"].Flag("f")
			require.True(t, ok)

			second := buildAndCommit(t, b, content(2, objs{"f": obj(flagruntime.KindFlags, row.next), setsName: sets}))
			served, ok := second.Runtime.FlagSets["a"].Flag("f")
			require.True(t, ok)

			assert.NotSame(t, oldFlag, served, "the running flag is not kept")
			assert.False(t, oldFlag.SameDefinition(served))
			row.check(assert.New(t), svc, served)
		})
	}
}

// A flag that a reload does not change keeps its running pointer, whatever the Service validated.
func TestBuilder_ReloadKeepsAnUnchangedFlag(t *testing.T) {
	t.Parallel()

	row := reloadRows()[1]
	svc := newService(t)
	b := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
	sets := setsObj(t, fset("a", src("f"), keyA))

	first := buildAndCommit(t, b, content(1, objs{"f": obj(flagruntime.KindFlags, row.old), setsName: sets}))
	// the same definition with another spelling of the file: the bytes differ, the flag does not
	respelled := append([]byte("# the same flag\n"), row.old...)
	second := buildAndCommit(t, b, content(2, objs{"f": obj(flagruntime.KindFlags, respelled), setsName: sets}))

	oldFlag, _ := first.Runtime.FlagSets["a"].Flag("f")
	kept, _ := second.Runtime.FlagSets["a"].Flag("f")
	assert.Same(t, oldFlag, kept)
}

// stepRow is a flag with a step that changes one thing of it at stepDate.
type stepRow struct {
	// field is the field the step changes ("Type.Field").
	field string
	name  string
	flag  []byte
	// wantChange is false for a field that a step does not apply: the tick finds nothing to report.
	wantChange bool
}

func stepRows() []stepRow {
	step := func(body string) string { return "date: " + stepDate + "\n" + body }

	withRule := func(ruleFields, stepBody string) []byte {
		return definitionFlag(partVars, partDefault, ruleLines("name: r\n"+ruleFields), stepLines(step(stepBody)))
	}

	stepRuleNamed := func(name, fields string) string {
		return "targeting:\n  - name: " + name + "\n    " + strings.ReplaceAll(fields, "\n", "\n    ")
	}

	stepRule := func(fields string) string { return stepRuleNamed("r", fields) }

	const pro = "query: '" + proRuleQuery + "'\n"

	return []stepRow{
		{
			field: "InternalFlag.Variations", name: "variations", wantChange: true,
			flag: definitionFlag(partVars, partDefault, stepLines(step("variations: {a: 7}"))),
		},
		{
			field: "InternalFlag.Rules", name: "a rule that the step adds", wantChange: true,
			flag: definitionFlag(partVars, partDefault,
				stepLines(step(stepRuleNamed("n", "query: '"+freeQuery+"'\nvariation: b")))),
		},
		{
			field: "InternalFlag.BucketingKey", name: stepNotApplied,
			flag: definitionFlag(partVars, partDefault, stepLines(step("bucketingKey: org"))),
		},
		{
			field: "InternalFlag.DefaultRule", name: "the default rule", wantChange: true,
			flag: definitionFlag(partVars, partDefault, stepLines(step("defaultRule: {variation: b}"))),
		},
		{
			field: "InternalFlag.Experimentation", name: "the start of the window, in the past before and after",
			wantChange: true,
			flag: definitionFlag(partVars, partDefault, "  experimentation: {start: 2029-01-01T00:00:00Z}",
				stepLines(step("experimentation: {start: 2029-06-01T00:00:00Z}"))),
		},
		{
			field: "InternalFlag.Scheduled", name: "the step does not apply a list of steps",
			flag: definitionFlag(partVars, partDefault,
				stepLines(step("scheduledRollout:\n  - date: 2031-01-01T00:00:00Z\n    version: x"))),
		},
		{
			field: "InternalFlag.TrackEvents", name: "trackEvents", wantChange: true,
			flag: definitionFlag(partVars, partDefault, "  trackEvents: false", stepLines(step("trackEvents: true"))),
		},
		{
			field: "InternalFlag.Disable", name: "disable", wantChange: true,
			flag: definitionFlag(partVars, partDefault, stepLines(step("disable: true"))),
		},
		{
			field: "InternalFlag.Version", name: "version", wantChange: true,
			flag: definitionFlag(partVars, partDefault, "  version: v1", stepLines(step("version: v2"))),
		},
		{
			field: "InternalFlag.Metadata", name: stepNotApplied,
			flag: definitionFlag(partVars, partDefault, stepLines(step("metadata: {owner: team-b}"))),
		},
		{
			// a step cannot set them (the flag is invalid then): the lists of the flag stay what they are
			field: "InternalFlag.SpanAttributes", name: "a step does not touch the lists of the flag",
			flag: definitionFlag(partVars, partDefault, "  spanAttributes: {requestHeaders: [x-a]}",
				stepLines(step("defaultRule: {variation: a}"))),
		},
		{
			field: "Rule.Name", name: "the name is the key of the rule that a step edits: a new name adds a rule",
			wantChange: true,
			flag: definitionFlag(partVars, partDefault, ruleLines(queryRule("r", proRuleQuery, "a")),
				stepLines(step(stepRuleNamed("other", "query: '"+freeQuery+"'\nvariation: b")))),
		},
		{
			field: "Rule.Query", name: "the query of a rule", wantChange: true,
			flag: withRule(pro+"variation: a", stepRule("query: '"+freeQuery+"'")),
		},
		{
			field: "Rule.VariationResult", name: "the variation of a rule", wantChange: true,
			flag: withRule(pro+"variation: a", stepRule("variation: b")),
		},
		{
			field: "Rule.Percentages", name: "the percentages of a rule", wantChange: true,
			flag: withRule(pro+"percentage: {a: 100, b: 0}", stepRule("percentage: {a: 0, b: 100}")),
		},
		{
			field: "Rule.ProgressiveRollout", name: "the end of a progressive rollout", wantChange: true,
			flag: withRule(pro+`progressiveRollout:
  initial: {variation: a, percentage: 0, date: 2020-01-01T00:00:00Z}
  end: {variation: b, percentage: 100, date: 2021-01-01T00:00:00Z}`,
				stepRule("progressiveRollout:\n  end: {variation: a}")),
		},
		{
			field: "Rule.Disable", name: "a rule is disabled", wantChange: true,
			flag: withRule(pro+"variation: b\ndisable: false", stepRule("disable: true")),
		},
		{
			field: "Rule.OnError", name: "onError", wantChange: true,
			flag: withRule(pro+"variation: b\nonError: skip", stepRule("onError: match")),
		},
		{
			field: "ScheduledStep.Date", name: "the date is when the step takes effect, not a change of it",
			flag: definitionFlag(partVars, partDefault, stepLines("date: 2031-01-01T00:00:00Z\nversion: later")),
		},
		{
			field: "ScheduledStep.InternalFlag", name: "a step that sets nothing that differs",
			flag: definitionFlag(partVars, partDefault, stepLines(step("defaultRule: {variation: a}"))),
		},
	}
}

// A step that changes only one field of a flag is reported by the tick that crosses its date, and a step that sets
// nothing a step applies, or what the flag already has, is not. A row for every field.
func TestEngine_ScheduleTick_ReportsEveryFieldOfAStep(t *testing.T) {
	t.Parallel()

	rows := stepRows()

	covered := make([]string, 0, len(rows))
	for _, row := range rows {
		covered = append(covered, row.field)
	}

	slices.Sort(covered)
	assert.Equal(t, everyField(), covered, "a row for every field of the flag, of its rules and of its steps")

	for _, row := range rows {
		t.Run(row.field+": "+row.name, func(t *testing.T) {
			t.Parallel()

			r := newRig(t, flagruntime.Hooks{})
			r.start()

			r.feed(content(1, objs{
				"f":      obj(flagruntime.KindFlags, row.flag),
				setsName: setsObj(t, fset("a", src("f"), keyA)),
			}))
			require.Equal(t, "a", r.nextChange().FlagSet)

			require.Zero(t, r.eng.ScheduleTick(at(10, 0)), "the first tick only records its time")

			if !row.wantChange {
				assert.Zero(t, r.eng.ScheduleTick(at(13, 0)))
				assert.Empty(t, r.eng.Changes())

				return
			}

			require.Equal(t, 1, r.eng.ScheduleTick(at(13, 0)), "the step is reported")
			assert.Equal(t, []string{"f"}, sortedKeys(r.nextChange().Diff.Updated))
		})
	}
}
