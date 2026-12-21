package flagdef_test

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// resolvedCorpus are the queries of both formats, valid ones, ones that fail when they are evaluated, and ones that
// do not compile.
type resolvedQueryCase struct {
	name, query string
	// wantInvalid is true for a query that the validation refuses.
	wantInvalid bool
}

func resolvedCorpus() []resolvedQueryCase {
	return []resolvedQueryCase{
		{name: "eq", query: `plan eq "pro"`},
		{name: "and", query: `plan eq "pro" and age gt 17`},
		{name: "or", query: `plan eq "free" or admin eq true`},
		{name: "in", query: `plan in ["pro", "team"]`},
		{name: "not in list", query: `not (plan in ["free"])`},
		{name: "co", query: `email co "@example.com"`},
		{name: "sw", query: `email sw "a@"`},
		{name: "pr", query: `plan pr`},
		{name: "not", query: `not (plan eq "pro")`},
		{name: "padded", query: "  plan eq \"pro\"  "},
		{name: "type mismatch fails at evaluation", query: `age gt "x"`},
		{name: "jsonlogic eq", query: jsonlogicPlanPro},
		{name: "jsonlogic and", query: `{"and": [{"==": [{"var": "plan"}, "pro"]}, {">": [{"var": "age"}, 17]}]}`},
		{name: "jsonlogic in", query: `{"in": [{"var": "plan"}, ["pro", "team"]]}`},
		{name: "does not parse", query: `plan eq`, wantInvalid: true},
		{name: "jsonlogic that is not valid", query: `{"==": `, wantInvalid: true},
	}
}

func resolvedContexts() []ffcontext.Context {
	return []ffcontext.Context{
		ffcontext.NewEvaluationContext("u0"),
		ffcontext.NewEvaluationContextBuilder("u1").AddCustom("plan", "pro").AddCustom("age", 30).Build(),
		ffcontext.NewEvaluationContextBuilder("u2").AddCustom("plan", "free").AddCustom("admin", true).Build(),
		ffcontext.NewEvaluationContextBuilder("u3").
			AddCustom("plan", "team").
			AddCustom("email", "a@example.com").
			Build(),
		ffcontext.NewEvaluationContextBuilder("u4").AddCustom("plan", 7).AddCustom("age", "old").Build(),
	}
}

func evaluateRuleOf(svc *flagdef.Service, r *flagdef.Rule, ctx ffcontext.Context) string {
	variation, err := r.Evaluate(svc, ctx.GetKey(), ctx, "f", false)
	if err != nil {
		return "error: " + err.Error()
	}

	return variation
}

// A rule that carries its evaluator decides exactly as the rule that is compiled by the text of its query.
func TestRule_Evaluate_ResolvedEqualsCompileByText(t *testing.T) {
	t.Parallel()

	for _, tt := range resolvedCorpus() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := newFlagWithQueries(tt.query)

			// the old path: a rule that was never validated looks its compiled query up by its text
			plain := flagdef.Rule{Name: new("plain"), Query: new(tt.query), VariationResult: new("on")}
			require.Nil(t, plain.Resolved)

			if tt.wantInvalid {
				require.Error(t, flg.IsValid(svc))
				assert.Nil(t, (*flg.Rules)[0].Resolved, "a flag that is refused resolves nothing")
				assert.NotPanics(t, func() { evaluateRuleOf(svc, &plain, resolvedContexts()[0]) })

				return
			}

			require.NoError(t, flg.IsValid(svc))

			resolved := &(*flg.Rules)[0]
			require.NotNil(t, resolved.Resolved)

			for _, ctx := range resolvedContexts() {
				assert.Equal(t, evaluateRuleOf(svc, &plain, ctx), evaluateRuleOf(svc, resolved, ctx), ctx.GetKey())
			}
		})
	}
}

// The evaluation does not look the query up: after Close dropped what the Service kept, the validated rule is
// evaluated without parsing or compiling anything, where the rule that was not validated rebuilds both.
func TestRule_Evaluate_ResolvedDoesNotLookQueriesUp(t *testing.T) {
	t.Parallel()

	for _, query := range []string{`plan eq "pro"`, jsonlogicPlanPro} {
		t.Run(query, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := validatedFlag(t, svc, query)
			resolved := &(*flg.Rules)[0]
			plain := flagdef.Rule{Query: new(query), VariationResult: new("on")}
			ctx := resolvedContexts()[1]

			svc.Close()

			before := svc.Stats()
			for range 5 {
				assert.Equal(t, "on", evaluateRuleOf(svc, resolved, ctx))
			}

			assert.Equal(t, before, svc.Stats(), "evaluating a resolved rule parses and compiles nothing")

			assert.Equal(t, "on", evaluateRuleOf(svc, &plain, ctx))
			assert.Equal(t, before.QueriesCompiled+1, svc.Stats().QueriesCompiled,
				"the rule that is not resolved compiles")
		})
	}
}

// One resolved rule is evaluated by many goroutines at once (run with -race).
func TestRule_Evaluate_ResolvedConcurrently(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flg := validatedFlag(t, svc, `plan eq "pro" and age gt 17`, `{"==": [{"var": "plan"}, "team"]}`)
	rules := *flg.Rules
	contexts := resolvedContexts()

	want := make([][]string, len(rules))
	for i := range rules {
		for _, ctx := range contexts {
			want[i] = append(want[i], evaluateRuleOf(svc, &rules[i], ctx))
		}
	}

	var wg sync.WaitGroup

	for range 16 {
		wg.Go(func() {
			for range 50 {
				for i := range rules {
					for c, ctx := range contexts {
						assert.Equal(t, want[i][c], evaluateRuleOf(svc, &rules[i], ctx))
					}
				}
			}
		})
	}

	wg.Wait()
}

// A step that replaces the query of a rule: before its date the old query decides, from it the new one does, and the
// rule of the flag that was built for the step is resolved with the new query.
func TestInternalFlag_Value_ScheduledStepReplacesQuery(t *testing.T) {
	t.Parallel()

	step := clocktest.Instant().Add(time.Hour)

	for _, validate := range []bool{true, false} {
		t.Run(fmt.Sprintf("validated=%t", validate), func(t *testing.T) {
			t.Parallel()

			flg := boundaryFlag()
			flg.Rules = &[]flagdef.Rule{{Name: new(vipRule), Query: new(`tier eq "vip"`), VariationResult: new("B")}}
			flg.Scheduled = &[]flagdef.ScheduledStep{{
				Date: flagspec.UTCPtr(step),
				Rules: &[]flagdef.Rule{
					{Name: new(vipRule), Query: new(`tier eq "gold"`)},
					{Name: new("added"), Query: new(`tier eq "silver"`), VariationResult: new("B")},
				},
			}}

			svc := flagdef.NewService()
			if validate {
				require.NoError(t, flg.IsValid(svc))
			}

			for _, probe := range []struct {
				at   time.Time
				want any
				tier string
			}{
				{tier: tierVIP, at: step.Add(-time.Nanosecond), want: valueNew},
				{tier: "gold", at: step.Add(-time.Nanosecond), want: valueOld},
				{tier: tierVIP, at: step, want: valueOld},
				{tier: "gold", at: step, want: valueNew},
				{tier: "silver", at: step.Add(time.Hour), want: valueNew},
				{tier: "silver", at: step.Add(-time.Hour), want: valueOld},
			} {
				value, _ := evaluateAt(svc, flg, "u", probe.tier, probe.at)
				assert.Equal(t, probe.want, value, "%s at %s", probe.tier, probe.at)
			}

			if validate {
				assert.Equal(t, `tier eq "vip"`, *(*flg.Rules)[0].Query,
					"the flag of the configuration is left as it was")
			}
		})
	}
}

// A step whose query does not parse is reported when the rule is evaluated, as it is for a rule without a resolved
// query: the rule does not apply.
func TestInternalFlag_Value_ScheduledStepWithBadQuery(t *testing.T) {
	t.Parallel()

	step := clocktest.Instant().Add(time.Hour)
	flg := boundaryFlag()
	flg.Scheduled = &[]flagdef.ScheduledStep{{
		Date: flagspec.UTCPtr(step),
		Rules: &[]flagdef.Rule{
			{Name: new(vipRule), Query: new(`tier eq`), VariationResult: new("B")},
		},
	}}

	value, _ := evaluateAt(flagdef.NewService(), flg, "u", tierVIP, step.Add(time.Minute))
	assert.Equal(t, valueOld, value)
}

// A resolved query belongs to the text it was resolved for.
func TestRule_Evaluate_ResolvedQueryChanged(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flg := validatedFlag(t, svc, `plan eq "pro"`)
	rule := (*flg.Rules)[0]
	rule.Query = new(`plan eq "free"`)

	pro, free := resolvedContexts()[1], resolvedContexts()[2]
	assert.Equal(t, "on", evaluateRuleOf(svc, &rule, free))
	assert.Contains(t, evaluateRuleOf(svc, &rule, pro), "error")

	merged := (*flg.Rules)[0]
	merged.MergeRules(flagdef.Rule{Query: new(`plan eq "team"`)})
	assert.Nil(t, merged.Resolved)
	assert.Equal(t, "on", evaluateRuleOf(svc, &merged, resolvedContexts()[3]))
}

// The resolved query is derived data: it never makes two flags differ, and a copy keeps deciding the same.
func TestInternalFlag_ResolvedQueryIsDerived(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	validated := validatedFlag(t, svc, `plan eq "pro"`, jsonlogicPlanPro)
	plain := newFlagWithQueries(`plan eq "pro"`, jsonlogicPlanPro)

	// the comparison holds under a precondition, so it is checked and not assumed: validation really resolved
	// the queries of one flag and not of the other
	for i := range *validated.Rules {
		assert.NotNil(t, (*validated.Rules)[i].Resolved, "the validated rule %d is resolved", i)
		assert.Nil(t, (*plain.Rules)[i].Resolved, "the plain rule %d is not resolved", i)
	}

	assert.True(t, cmp.Equal(validated, plain))
	assert.True(t, (*flagdef.ResolvedQuery)(nil).Equal(nil))

	copied := validated.DeepCopy()

	svc.Close()

	stats := svc.Stats()
	for i := range *copied.Rules {
		evaluateRuleOf(svc, &(*copied.Rules)[i], resolvedContexts()[1])
	}

	assert.Equal(t, stats, svc.Stats(), "a copy keeps its resolved queries: evaluating it parses and compiles nothing")

	svc = flagdef.NewService()
	for i := range *copied.Rules {
		assert.Equal(t,
			evaluateRuleOf(svc, &(*validated.Rules)[i], resolvedContexts()[1]),
			evaluateRuleOf(svc, &(*copied.Rules)[i], resolvedContexts()[1]))
	}
}

// Flags validated with distinct copies of the same query text share the resolved query and keep using it without
// recompiling after Close; replacing Rule.Query still invalidates it.
func TestRule_Evaluate_SharedClonedQueryInterned(t *testing.T) {
	t.Parallel()

	const raw = `plan eq "pro" and age gt 17`

	svc := flagdef.NewService()
	first := validatedFlag(t, svc, strings.Clone(raw))
	second := validatedFlag(t, svc, strings.Clone(raw))

	firstRule := &(*first.Rules)[0]
	secondRule := &(*second.Rules)[0]

	require.NotNil(t, firstRule.Resolved)
	assert.Same(t, firstRule.Resolved, secondRule.Resolved)

	origQuery := strings.Clone(raw)
	other := &flagdef.InternalFlag{
		Variations:  &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
		Rules:       &[]flagdef.Rule{{Name: new("r"), Query: &origQuery, VariationResult: new("on")}},
		DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
	}
	origPtr := (*other.Rules)[0].Query
	require.NoError(t, other.IsValid(svc))
	assert.NotSame(t, origPtr, (*other.Rules)[0].Query, "resolve replaces the *string rather than mutating in place")

	svc.Close()

	before := svc.Stats()
	pro := resolvedContexts()[1]
	assert.Equal(t, "on", evaluateRuleOf(svc, firstRule, pro))
	assert.Equal(t, "on", evaluateRuleOf(svc, secondRule, pro))
	assert.Equal(t, "on", evaluateRuleOf(svc, &(*other.Rules)[0], pro))
	assert.Equal(t, before, svc.Stats(), "evaluating shared cloned rules compiles nothing")

	replaced := *secondRule
	replaced.Query = new(`plan eq "free"`)
	assert.Equal(t, "on", evaluateRuleOf(svc, &replaced, resolvedContexts()[2]))
	assert.Contains(t, evaluateRuleOf(svc, &replaced, pro), "error")
}
