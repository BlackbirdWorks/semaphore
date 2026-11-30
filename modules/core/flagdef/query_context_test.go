package flagdef_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	nikunjyPlanPro   = `plan eq "pro"`
	nikunjyPlanFree  = `plan eq "free"`
	jsonlogicPlanPro = `{"==": [{"var": "plan"}, "pro"]}`
	teamPlan         = "team"
)

func TestRule_Evaluate_ContextAttributes(t *testing.T) {
	t.Parallel()

	const (
		anonymousFalse = `anonymous eq false`
		keyIsUserOne   = `key eq "user-1"`
		targetingKey   = `targetingKey eq "user-1"`
	)

	withPlan := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()
	withoutPlan := ffcontext.NewEvaluationContext(fixtures.UserKeyOne)

	tests := []struct {
		ctx   ffcontext.Context
		name  string
		query string
		want  bool
	}{
		{name: "nikunjy custom attribute", ctx: withPlan, query: nikunjyPlanPro, want: true},
		{name: "nikunjy other custom attribute value", ctx: withPlan, query: nikunjyPlanFree},
		{name: "nikunjy no custom attribute", ctx: withoutPlan, query: nikunjyPlanPro},
		{name: "nikunjy key", ctx: withoutPlan, query: keyIsUserOne, want: true},
		{name: "nikunjy targeting key", ctx: withoutPlan, query: targetingKey, want: true},
		{name: "nikunjy anonymous", ctx: withoutPlan, query: anonymousFalse, want: true},
		{name: "jsonlogic custom attribute", ctx: withPlan, query: jsonlogicPlanPro, want: true},
		{name: "jsonlogic other custom attribute value", ctx: withPlan, query: `{"==": [{"var": "plan"}, "free"]}`},
		{name: "jsonlogic no custom attribute", ctx: withoutPlan, query: jsonlogicPlanPro},
		{name: "jsonlogic key", ctx: withoutPlan, query: `{"==": [{"var": "key"}, "user-1"]}`, want: true},
		{
			name: "jsonlogic targeting key", ctx: withoutPlan,
			query: `{"==": [{"var": "targetingKey"}, "user-1"]}`, want: true,
		},
		{name: "jsonlogic anonymous", ctx: withoutPlan, query: `{"==": [{"var": "anonymous"}, false]}`, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, matches(t, flagdef.NewService(), tt.query, tt.ctx))
		})
	}
}

// A context that cannot be read as JSON is logged by every JsonLogic rule that reads it, and no rule applies.
func TestInternalFlag_Value_UnreadableContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value any
		name  string
		// wantLogged is what the log has for each JsonLogic rule that was evaluated
		wantLogged string
	}{
		{
			name:       "context that does not encode",
			value:      make(chan int),
			wantLogged: "encoding the evaluation context: json: unsupported type: chan int",
		},
		{
			name:       "context that encodes but does not decode",
			value:      json.Number("1e1000"),
			wantLogged: "decoding the evaluation context: json: cannot unmarshal number 1e1000",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logs bytes.Buffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
			flg := &flagdef.InternalFlag{
				Variations: &map[string]*any{"on": new(any("on")), variantOff: new(any(variantOff))},
				Rules: &[]flagdef.Rule{
					{Query: new(`{"==": [{"var": "key"}, "user-1"]}`), VariationResult: new("on")},
					{Query: new(`{"!=": [{"var": "key"}, "user-2"]}`), VariationResult: new("on")},
				},
				DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
			}
			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).AddCustom("bad", tt.value).Build()

			value, details := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})

			assert.Equal(t, variantOff, value, "no rule sees partial data")
			assert.Equal(t, variantOff, details.Variant)
			assert.Equal(
				t,
				2,
				bytes.Count(logs.Bytes(), []byte(tt.wantLogged)),
				"once for each rule: %s",
				logs.String(),
			)
		})
	}
}

func TestInternalFlag_Value_RulesOfBothQueryFormats(t *testing.T) {
	t.Parallel()

	internalFlag := flagdef.InternalFlag{
		Variations: &map[string]*any{
			flagdef.NikunjyQueryFormat:   new(any(flagdef.NikunjyQueryFormat)),
			flagdef.JSONLogicQueryFormat: new(any(flagdef.JSONLogicQueryFormat)),
			jsonlogicTwo:                 new(any(jsonlogicTwo)),
			fixtures.FlagsetDefault:      new(any(fixtures.FlagsetDefault)),
		},
		Rules: &[]flagdef.Rule{
			{Query: new(nikunjyPlanFree), VariationResult: new(flagdef.NikunjyQueryFormat)},
			{Query: new(jsonlogicPlanPro), VariationResult: new(flagdef.JSONLogicQueryFormat)},
			{Query: new(`{"==": [{"var": "plan"}, "team"]}`), VariationResult: new(jsonlogicTwo)},
		},
		DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.FlagsetDefault)},
	}

	tests := []struct {
		name string
		plan string
		want string
	}{
		{name: "nikunjy rule matches", plan: fixtures.PlanFree, want: flagdef.NikunjyQueryFormat},
		{
			name: "nikunjy rule misses and jsonlogic rule matches", plan: fixtures.PlanPro,
			want: flagdef.JSONLogicQueryFormat,
		},
		{name: "first jsonlogic rule misses and second jsonlogic rule matches", plan: teamPlan, want: jsonlogicTwo},
		{name: "no rule matches", plan: "enterprise", want: fixtures.FlagsetDefault},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
				AddCustom(fixtures.AttrPlan, tt.plan).
				Build()

			value, details := internalFlag.Value(
				"mixed-formats",
				ctx,
				flagdef.Context{Service: flagdef.NewService()},
			)

			assert.Equal(t, tt.want, value)
			assert.Equal(t, tt.want, details.Variant)
		})
	}
}

// countingContext counts how often the evaluation reads the attributes of the context, which is what converting the
// context for the query engines does (once, for every query rule of the evaluation).
type countingContext struct {
	ffcontext.Context

	reads atomic.Int64
}

func (c *countingContext) GetCustom() map[string]any {
	c.reads.Add(1)

	return c.Context.GetCustom()
}

func TestInternalFlag_Value_ContextConversions(t *testing.T) {
	t.Parallel()

	noQuery := flagdef.Rule{Name: new("plain"), VariationResult: new(variantOn)}

	tests := []struct {
		name      string
		rules     []flagdef.Rule
		wantReads int64
	}{
		{name: "a flag without rules does not convert the context", wantReads: 0},
		{name: "a rule without a query does not convert it", rules: []flagdef.Rule{noQuery}, wantReads: 0},
		{
			name:      "a query that is not reached does not convert it",
			rules:     []flagdef.Rule{noQuery, queryRule("b", jsonlogicPlanPro)},
			wantReads: 0,
		},
		{
			name:      "one query converts it once",
			rules:     []flagdef.Rule{queryRule("a", nikunjyPlanFree)},
			wantReads: 1,
		},
		{
			name: "two queries of one format share the conversion",
			rules: []flagdef.Rule{
				queryRule("a", nikunjyPlanFree), queryRule("b", nikunjyPlanPro),
			},
			wantReads: 1,
		},
		{
			name: "queries of both formats share the conversion",
			rules: []flagdef.Rule{
				queryRule("a", nikunjyPlanFree), queryRule("b", jsonlogicPlanPro),
			},
			wantReads: 1,
		},
		{
			name:      "a rule without a query after a query rule does not convert it again",
			rules:     []flagdef.Rule{queryRule("a", jsonlogicPlanPro), noQuery},
			wantReads: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flag := onOffFlag(tt.rules...)
			dated := ffcontext.NewEvaluationContext(statsKey)
			dated.AddCustomAttribute("plan", teamPlan)
			ctx := &countingContext{Context: atFixedNow(dated)}

			flag.Value(statsKey, ctx, flagdef.Context{Service: svc})

			assert.Equal(t, tt.wantReads, ctx.reads.Load())
		})
	}
}
