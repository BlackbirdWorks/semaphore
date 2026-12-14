package flagdef_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/internalerror"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	invalidJSONQuery   = `{"==": [{"var": "key"}, "abc"]`
	multiLineVarKeyAbc = "{\n  \"==\": [{\"var\": \"key\"}, \"abc\"]\n}"
)

func TestRule_GetQueryFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		want  flagdef.QueryFormat
		// wantVariation is the variation of a rule with the query for the user abc: empty when the rule does not apply
		wantVariation string
	}{
		{name: "nikunjy query", query: keyEqAbc, want: flagdef.NikunjyQueryFormat, wantVariation: "A"},
		{name: "jsonlogic query", query: varKeyAbc, want: flagdef.JSONLogicQueryFormat, wantVariation: "A"},
		{
			name:          "multi-line jsonlogic",
			query:         multiLineVarKeyAbc,
			want:          flagdef.JSONLogicQueryFormat,
			wantVariation: "A",
		},
		{
			name:  "newline in a json string",
			query: "{\"==\": [{\"var\": \"key\"}, \"a\nbc\"]}",
			want:  flagdef.NikunjyQueryFormat,
		},
		{
			name:  "operands on consecutive lines",
			query: "{\"in\": [{\"var\": \"n\"}, [1\n2]]}",
			want:  flagdef.NikunjyQueryFormat,
		},
		{
			name:  "invalid json",
			query: invalidJSONQuery,
			want:  flagdef.NikunjyQueryFormat,
		},
		{name: "blank", query: "", want: flagdef.NikunjyQueryFormat, wantVariation: "A"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := flagdef.Rule{Query: &tt.query, VariationResult: new("A")}

			assert.Equal(t, tt.want, r.GetQueryFormat(), "validation")

			got, _ := r.Evaluate(
				flagdef.NewService(),
				fixtures.UserKeyAbc,
				ffcontext.NewEvaluationContext(fixtures.UserKeyAbc),
				fixtures.FlagKeyBare,
				false,
			)
			assert.Equal(t, tt.wantVariation, got, "evaluation reads the query in the same format")
		})
	}
}

func TestRule_GetTrimmedQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "nikunjy query", query: keyEqAbc, want: keyEqAbc},
		{name: "jsonlogic query", query: varKeyAbc, want: varKeyAbc},
		{name: "multi-line jsonlogic is kept as written", query: multiLineVarKeyAbc, want: multiLineVarKeyAbc},
		{name: "invalid json", query: invalidJSONQuery, want: invalidJSONQuery},
		{name: "empty", query: "", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := flagdef.Rule{Query: &tt.query}

			assert.Equal(t, tt.want, r.GetTrimmedQuery())
		})
	}
}

// The map given to the query engines is recycled between evaluations: an attribute of an
// evaluation must never be visible to another one.
func TestInternalFlag_Value_RecycledQueryMapDoesNotLeak(t *testing.T) {
	t.Parallel()

	flg := &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"A": new(any("a")),
			"B": new(any("b")),
		},
		Rules:       &[]flagdef.Rule{{Query: new(`secret eq "x"`), VariationResult: new("A")}},
		DefaultRule: &flagdef.Rule{VariationResult: new("B")},
	}
	svc := flagdef.NewService()
	require.NoError(t, flg.IsValid(svc))

	tests := []struct {
		name string
		ctx  ffcontext.Context
		want string
	}{
		{
			name: "context with the attribute matches", want: "a",
			ctx: ffcontext.NewEvaluationContextBuilder("u1").AddCustom(fixtures.SecretValue, "x").Build(),
		},
		{
			name: "context without the attribute does not match", want: "b",
			ctx: ffcontext.NewEvaluationContextBuilder("u2").AddCustom("other", "x").Build(),
		},
		{
			name: "attribute with another value does not match", want: "b",
			ctx: ffcontext.NewEvaluationContextBuilder("u3").AddCustom(fixtures.SecretValue, "y").Build(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runParallel(300, func(int) {
				// interleave with a matching context to recycle a map holding the attribute
				_, _ = flg.Value(
					fixtures.FlagKeyBare,
					ffcontext.NewEvaluationContextBuilder("m").AddCustom(fixtures.SecretValue, "x").Build(),
					flagdef.Context{Service: svc},
				)
				v, _ := flg.Value(fixtures.FlagKeyBare, tt.ctx, flagdef.Context{Service: svc})
				assert.Equal(t, tt.want, v)
			})
		})
	}
}

const (
	quotedBracketBreak = "key eq \"ab[\nc\""
	quotedLetterBreak  = "key eq \"ab\nc\""
)

const newlineInString = "{\"==\": [{\"var\": \"key\"}, \"a\nbc\"]}"

const consecutiveOperands = "{\"in\": [{\"var\": \"n\"}, [1\n2]]}"

func multilineFlag(query string, scheduled bool) *flagdef.InternalFlag {
	rule := flagdef.Rule{Query: &query, VariationResult: new("A")}
	flg := &flagdef.InternalFlag{
		Variations:  &map[string]*any{"A": new(any("a")), "B": new(any("b"))},
		DefaultRule: &flagdef.Rule{VariationResult: new("B")},
	}

	if scheduled {
		flg.Scheduled = &[]flagdef.ScheduledStep{
			{Rules: &[]flagdef.Rule{rule}, Date: flagspec.UTCPtr(fixedNow().Add(-time.Hour))},
		}
	} else {
		flg.Rules = &[]flagdef.Rule{rule}
	}

	return flg
}

func TestInternalFlag_MultilineQueries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantValue any
		name      string
		query     string
		key       string // the evaluation key; fixtures.UserKeyAbc when empty
		n         int
		scheduled bool
		evalOnly  bool // skip load-time validation: a scheduled step is evaluated without it
		wantValid bool
	}{
		{
			name: "jsonlogic operands on consecutive lines are not joined", wantValid: false,
			query: consecutiveOperands,
		},
		{
			name: "jsonlogic multi-line equals its single-line form", wantValid: true, wantValue: "a",
			query: "{\"in\": [\n  {\"var\": \"n\"},\n  [1, 2]\n]}",
		},
		{
			name: "jsonlogic with CRLF line ends", wantValid: true, wantValue: "a",
			query: "{\"in\": [\r\n  {\"var\": \"n\"},\r\n  [1, 2]\r\n]}",
		},
		{
			name: "jsonlogic with leading and trailing blank lines", wantValid: true, wantValue: "a",
			query: "\n\n{\"in\": [{\"var\": \"n\"}, [1, 2]]}\n\n",
		},
		{
			name: "jsonlogic string literal containing a newline is rejected", wantValid: false,
			query: newlineInString,
		},
		{
			name:      "jsonlogic string literal containing a newline is rejected at load in a scheduled step",
			wantValid: false, scheduled: true,
			query: newlineInString,
		},
		{
			name: "nikunjy quoted break after a bracket matches the key joined with one space", wantValid: true,
			key: "ab[ c", wantValue: "a", query: quotedBracketBreak,
		},
		{
			name: "nikunjy quoted break after a bracket does not match the unjoined key", wantValid: true,
			key: "ab[c", wantValue: "b", query: quotedBracketBreak,
		},
		{
			name: "nikunjy quoted break after a bracket does not match the double-spaced key", wantValid: true,
			key: "ab[  c", wantValue: "b", query: quotedBracketBreak,
		},
		{
			name: "nikunjy quoted break after a letter matches the key joined with one space", wantValid: true,
			key: "ab c", wantValue: "a", query: quotedLetterBreak,
		},
		{
			name: "nikunjy quoted break after a letter does not match the unjoined key", wantValid: true,
			key: fixtures.UserKeyAbc, wantValue: "b", query: quotedLetterBreak,
		},
		{
			name: "nikunjy quoted break after a letter does not match the double-spaced key", wantValid: true,
			key: "ab  c", wantValue: "b", query: quotedLetterBreak,
		},
		{
			name: "jsonlogic multi-line in a scheduled step", wantValid: true, wantValue: "a", scheduled: true,
			query: "{\"in\": [\n  {\"var\": \"n\"},\n  [1, 2]\n]}",
		},
		{
			name:     "jsonlogic operands on consecutive lines are not evaluated as one number (scheduled step)",
			evalOnly: true, scheduled: true, n: 12, wantValid: true, wantValue: "b",
			query: consecutiveOperands,
		},
		{
			name:     "jsonlogic operands on consecutive lines are not evaluated as one number",
			evalOnly: true, n: 12, wantValid: true, wantValue: "b",
			query: consecutiveOperands,
		},
		{
			name:     "jsonlogic string literal containing a newline is not evaluated as joined text",
			evalOnly: true, n: 1, wantValid: true, wantValue: "b",
			query: newlineInString,
		},
		{
			name: "nikunjy operator and operand on consecutive lines", wantValid: true, wantValue: "a",
			query: "n eq\n1",
		},
		{
			name: "nikunjy keywords on consecutive lines", wantValid: true, wantValue: "a",
			query: "n eq 1\nand key eq \"abc\"",
		},
		{
			name: "nikunjy list across lines", wantValid: true, wantValue: "a",
			query: "n in [\n1,\n2\n]",
		},
		{
			name: "nikunjy key list of the multi-line query testdata", wantValid: true, wantValue: "a",
			query: "key in [\n\"abc\",\n\"random-key-1\",\n\"random-key-2\"\n]",
		},
		{
			name: "nikunjy with CRLF line ends", wantValid: true, wantValue: "a",
			query: "n eq 1\r\n  and key eq \"abc\"\r\n",
		},
		{
			name: "nikunjy with leading and trailing blank lines", wantValid: true, wantValue: "a",
			query: "\n\nn eq 1\n\n",
		},
		{
			name: "nikunjy upstream-style trailing-space continuation", wantValid: true, wantValue: "a",
			query: "n eq 1 and \n    key eq \"abc\"",
		},
		{
			name: "nikunjy string literal containing a newline does not equal the joined text", wantValid: true,
			wantValue: "b", query: "key eq \"a\nbc\"",
		},
		{
			name: "nikunjy multi-line in a scheduled step", wantValid: true, wantValue: "a", scheduled: true,
			query: "n eq 1\nand key eq \"abc\"",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := multilineFlag(tt.query, tt.scheduled)

			var err error
			if !tt.evalOnly {
				err = flg.IsValid(svc)
			}

			if !tt.wantValid {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)

			number := tt.n
			if number == 0 {
				number = 1
			}

			key := tt.key
			if key == "" {
				key = fixtures.UserKeyAbc
			}

			ctx := atFixedNow(ffcontext.NewEvaluationContextBuilder(key).AddCustom("n", number).Build())
			got, _ := flg.Value("flag", ctx, flagdef.Context{Service: svc, DefaultSdkValue: "sdk"})
			assert.Equal(t, tt.wantValue, got)
		})
	}
}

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
			wantLogged: "error while marshalling the context for the jsonlogic query",
		},
		{
			name:       "context that encodes but does not decode",
			value:      jsonkit.Number("1e1000"),
			wantLogged: "error while marshalling the context for the jsonlogic query",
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

const (
	anyone   = "anyone"
	user42   = "user-42"
	variantB = "variant-b"
)

func TestNikunjyPool_Evaluate(t *testing.T) {
	t.Parallel()

	type args struct {
		key       string
		ctx       ffcontext.Context
		flagName  string
		isDefault bool
	}

	tests := []struct {
		wantErr assert.ErrorAssertionFunc
		rule    flagdef.Rule
		name    string
		want    string
		args    args
	}{
		{
			name: "simple match",
			rule: flagdef.Rule{
				Name:            new("pool-simple-match"),
				VariationResult: new("on"),
				Query:           new(keyEqAbc),
			},
			args: args{
				key:      fixtures.UserKeyAbc,
				ctx:      ffcontext.NewEvaluationContext(fixtures.UserKeyAbc),
				flagName: "test-pool",
			},
			want:    "on",
			wantErr: assert.NoError,
		},
		{
			name: "simple no-match",
			rule: flagdef.Rule{
				Name:            new("pool-simple-nomatch"),
				VariationResult: new("on"),
				Query:           new(keyEqAbc),
			},
			args: args{
				key:      "xyz",
				ctx:      ffcontext.NewEvaluationContext("xyz"),
				flagName: "test-pool",
			},
			wantErr: func(t assert.TestingT, err error, _ ...any) bool {
				var target *internalerror.RuleNotApplyError

				return assert.ErrorAs(t, err, &target)
			},
		},
		{
			name: "multi-predicate match",
			rule: flagdef.Rule{
				Name:            new("pool-multi-match"),
				VariationResult: new(variantB),
				Query:           new(`language eq "ar" and premium eq true`),
			},
			args: args{
				key: user42,
				ctx: ffcontext.NewEvaluationContextBuilder(user42).
					AddCustom(language, "ar").
					AddCustom("premium", true).
					Build(),
				flagName: "test-pool-multi",
			},
			want:    variantB,
			wantErr: assert.NoError,
		},
		{
			name: "multi-predicate no-match (one attribute fails)",
			rule: flagdef.Rule{
				Name:            new("pool-multi-nomatch"),
				VariationResult: new(variantB),
				Query:           new(`language eq "ar" and premium eq true`),
			},
			args: args{
				key: user42,
				ctx: ffcontext.NewEvaluationContextBuilder(user42).
					AddCustom(language, "ar").
					AddCustom("premium", false).
					Build(),
				flagName: "test-pool-multi",
			},
			wantErr: func(t assert.TestingT, err error, _ ...any) bool {
				var target *internalerror.RuleNotApplyError

				return assert.ErrorAs(t, err, &target)
			},
		},
		{
			name: "repeated evaluation hits cache",
			rule: flagdef.Rule{
				Name:            new("pool-cache-hit"),
				VariationResult: new("cached"),
				Query:           new(`key eq "repeat"`),
			},
			args: args{
				key:      "repeat",
				ctx:      ffcontext.NewEvaluationContext("repeat"),
				flagName: "test-pool-cache",
			},
			want:    "cached",
			wantErr: assert.NoError,
		},
		{
			name: "invalid query syntax is treated as rule-not-apply",
			rule: flagdef.Rule{
				Name:            new("pool-invalid-syntax"),
				VariationResult: new("on"),
				Query:           new(`??? not a valid query !!!`),
			},
			args: args{
				key:      fixtures.UserKeyOne,
				ctx:      ffcontext.NewEvaluationContext(fixtures.UserKeyOne),
				flagName: "test-pool-invalid",
			},
			wantErr: func(t assert.TestingT, err error, _ ...any) bool {
				var target *internalerror.RuleNotApplyError

				return assert.ErrorAs(t, err, &target)
			},
		},
		{
			name: "empty query matches any context (rule applies)",
			rule: flagdef.Rule{
				Name:            new("pool-empty-query"),
				VariationResult: new("default-var"),
				Query:           new(""),
			},
			args: args{
				key:      anyone,
				ctx:      ffcontext.NewEvaluationContext(anyone),
				flagName: "test-pool-empty",
			},
			want:    "default-var",
			wantErr: assert.NoError,
		},
		{
			name: "nil query matches any context (rule applies)",
			rule: flagdef.Rule{
				Name:            new("pool-nil-query"),
				VariationResult: new("nil-var"),
			},
			args: args{
				key:      anyone,
				ctx:      ffcontext.NewEvaluationContext(anyone),
				flagName: "test-pool-nil",
			},
			want:    "nil-var",
			wantErr: assert.NoError,
		},
		{
			name: "query referencing missing attribute does not match",
			rule: flagdef.Rule{
				Name:            new("pool-missing-attr"),
				VariationResult: new("on"),
				Query:           new(`missingField eq "value"`),
			},
			args: args{
				key:      fixtures.UserKeyOne,
				ctx:      ffcontext.NewEvaluationContext(fixtures.UserKeyOne),
				flagName: "test-pool-missing-attr",
			},
			wantErr: func(t assert.TestingT, err error, _ ...any) bool {
				var target *internalerror.RuleNotApplyError

				return assert.ErrorAs(t, err, &target)
			},
		},
		{
			name: "invalid query returns empty variation",
			rule: flagdef.Rule{
				Name:            new("pool-invalid-empty-var"),
				VariationResult: new("on"),
				Query:           new(`@@@ garbage`),
			},
			args: args{
				key:      fixtures.UserKeyOne,
				ctx:      ffcontext.NewEvaluationContext(fixtures.UserKeyOne),
				flagName: "test-pool-invalid-var",
			},
			want: "",
			wantErr: func(t assert.TestingT, err error, _ ...any) bool {
				var target *internalerror.RuleNotApplyError

				return assert.ErrorAs(t, err, &target)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.rule.Evaluate(
				flagdef.NewService(),
				tt.args.key,
				tt.args.ctx,
				tt.args.flagName,
				tt.args.isDefault,
			)
			if tt.wantErr != nil {
				tt.wantErr(t, err)
			}

			if tt.want != "" {
				assert.Equal(t, tt.want, got)
			}

			if tt.name == "repeated evaluation hits cache" {
				got2, err2 := tt.rule.Evaluate(
					flagdef.NewService(),
					tt.args.key,
					tt.args.ctx,
					tt.args.flagName,
					tt.args.isDefault,
				)
				require.NoError(t, err2)
				assert.Equal(t, got, got2)
			}
		})
	}
}

func TestNikunjyPool_ConcurrentEvaluations(t *testing.T) {
	t.Parallel()

	rule := flagdef.Rule{
		Name:            new("pool-concurrent"),
		VariationResult: new("on"),
		Query:           new(`key eq "concurrent-user"`),
	}
	ctx := ffcontext.NewEvaluationContext("concurrent-user")

	const goroutines = 50

	var wg sync.WaitGroup

	results := make([]string, goroutines)
	errs := make([]error, goroutines)

	for i := range goroutines {
		wg.Go(func() {
			idx := i

			results[idx], errs[idx] = rule.Evaluate(
				flagdef.NewService(),
				"concurrent-user",
				ctx,
				"test-concurrent",
				false,
			)
		})
	}

	wg.Wait()

	for i := range goroutines {
		require.NoError(t, errs[i], "goroutine %d returned an error", i)
		assert.Equal(t, "on", results[i], "goroutine %d returned wrong variation", i)
	}
}

func TestNikunjyPool_ConcurrentDifferentQueries(t *testing.T) {
	t.Parallel()

	const (
		numQueries         = 10
		goroutinesPerQuery = 5
	)

	type queryCase struct {
		rule flagdef.Rule
		ctx  ffcontext.Context
		key  string
	}

	cases := make([]queryCase, numQueries)
	for i := range numQueries {
		attr := fmt.Sprintf("attr_%d", i)
		cases[i] = queryCase{
			rule: flagdef.Rule{
				Name:            new(fmt.Sprintf("pool-diffquery-%d", i)),
				VariationResult: new(fmt.Sprintf("var-%d", i)),
				Query:           new(attr + ` eq "val"`),
			},
			ctx: ffcontext.NewEvaluationContextBuilder(fmt.Sprintf("user-%d", i)).
				AddCustom(attr, "val").
				Build(),
			key: fmt.Sprintf("user-%d", i),
		}
	}

	var wg sync.WaitGroup

	total := numQueries * goroutinesPerQuery

	type result struct {
		err       error
		variation string
	}

	results := make([]result, total)

	for i := range cases {
		for j := range goroutinesPerQuery {
			idx := i*goroutinesPerQuery + j
			qc := cases[i]

			wg.Go(func() {
				v, err := qc.rule.Evaluate(flagdef.NewService(), qc.key, qc.ctx, "test-diffquery", false)
				results[idx] = result{variation: v, err: err}
			})
		}
	}

	wg.Wait()

	for i := range cases {
		expected := fmt.Sprintf("var-%d", i)
		for j := range goroutinesPerQuery {
			idx := i*goroutinesPerQuery + j
			require.NoError(t, results[idx].err, "query %d goroutine %d returned an error", i, j)
			assert.Equal(t, expected, results[idx].variation, "query %d goroutine %d returned wrong variation", i, j)
		}
	}
}

func TestNikunjyPool_ConcurrentInvalidQueries(t *testing.T) {
	t.Parallel()

	rule := flagdef.Rule{
		Name:            new("pool-concurrent-invalid"),
		VariationResult: new("on"),
		Query:           new(`!!! invalid syntax !!!`),
	}
	ctx := ffcontext.NewEvaluationContext(fixtures.UserKeyOne)

	const goroutines = 30

	var wg sync.WaitGroup

	errs := make([]error, goroutines)
	results := make([]string, goroutines)

	for i := range goroutines {
		wg.Go(func() {
			idx := i

			results[idx], errs[idx] = rule.Evaluate(
				flagdef.NewService(),
				fixtures.UserKeyOne,
				ctx,
				"test-concurrent-invalid",
				false,
			)
		})
	}

	wg.Wait()

	for i := range goroutines {
		var target *internalerror.RuleNotApplyError
		require.ErrorAs(t, errs[i], &target, "goroutine %d should get RuleNotApplyError", i)
		assert.Empty(t, results[i], "goroutine %d should return empty variation", i)
	}
}

const (
	nobody      = "nobody"
	user0000001 = "user-0000001"
	userRepl    = "user-replaced"
	idPrefix    = "user-"
)

// idList returns `key in ["user-0000000", ...]` with count ids, where the id at position replaced (if it is not
// negative) is changed to replacement. A query of 200 ids is long enough to be given a key by validation.
func idList(count, replaced int, replacement string) string {
	var builder strings.Builder

	builder.Grow(count*16 + 16)
	_, _ = builder.WriteString(`key in [`)

	for i := range count {
		if i > 0 {
			_, _ = builder.WriteString(", ")
		}

		if i == replaced {
			fmt.Fprintf(&builder, `"%s"`, replacement)

			continue
		}

		fmt.Fprintf(&builder, `"user-%07d"`, i)
	}

	_, _ = builder.WriteString(`]`)

	return builder.String()
}

// applies reports whether the rule applies to the evaluation context of key.
func applies(svc *flagdef.Service, r *flagdef.Rule, key string) bool {
	_, err := r.Evaluate(svc, key, ffcontext.NewEvaluationContext(key), "test-flag", false)

	return err == nil
}

func validatedFlag(tb testing.TB, svc *flagdef.Service, queries ...string) *flagdef.InternalFlag {
	tb.Helper()

	f := newFlagWithQueries(queries...)
	require.NoError(tb, f.IsValid(svc))

	return f
}

// A validated rule is evaluated through the key that validation saved in it. The rule that was changed, copied or
// given a key by hand is always evaluated with the evaluator of the query it has.
func TestRule_Evaluate_ValidatedQueryThatWasChanged(t *testing.T) {
	t.Parallel()

	listA, listB := idList(200, -1, ""), idList(200, 1, userRepl)

	tests := []struct {
		// mutate changes a validated rule, or returns another rule to evaluate.
		mutate func(r *flagdef.Rule) *flagdef.Rule
		name   string
		// wantMatches and wantNoMatch are keys that must (not) apply to the rule afterwards.
		wantMatches, wantNoMatch string
	}{
		{
			name:        "unchanged rule",
			mutate:      func(r *flagdef.Rule) *flagdef.Rule { return r },
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "copy of the rule keeps the hash",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				c := *r

				return &c
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "query rewritten through its pointer is never evaluated with the old evaluator",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				*r.Query = listB

				return r
			},
			wantMatches: userRepl, wantNoMatch: user0000001,
		},
		{
			name: "another query with the hash of the old one",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				q := listB
				c := *r
				c.Query = &q

				return &c
			},
			wantMatches: userRepl, wantNoMatch: user0000001,
		},
		{
			name: "same text in another string keeps the evaluator",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				c := *r
				q := strings.Clone(*r.Query)
				c.Query = &q

				return &c
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "merging a query resets the hash",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				q := listB
				r.MergeRules(flagdef.Rule{Query: &q})

				return r
			},
			wantMatches: userRepl, wantNoMatch: user0000001,
		},
		{
			name: "hash that is not the one of any query",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				c := *r
				c.QueryHash = 12345

				return &c
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "rule that was not validated",
			mutate: func(*flagdef.Rule) *flagdef.Rule {
				return &flagdef.Rule{Query: new(listA), VariationResult: new("on")}
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := validatedFlag(t, svc, listA)
			require.NotZero(t, (*flg.Rules)[0].QueryHash)

			r := tt.mutate(&(*flg.Rules)[0])

			assert.True(t, applies(svc, r, tt.wantMatches))
			assert.False(t, applies(svc, r, tt.wantNoMatch))
			runtime.KeepAlive(flg)
		})
	}
}

// A rule is given a key by validation when its query is a nikunjy query of at least 1024 bytes; the key is never
// serialized and never makes two flags differ.
func TestRule_QueryHash(t *testing.T) {
	t.Parallel()

	long := idList(200, -1, "")
	justUnder := `key eq "` + strings.Repeat("a", 1024-len(`key eq ""`)-1) + `"`
	exactly := `key eq "` + strings.Repeat("a", 1024-len(`key eq ""`)) + `"`

	tests := []struct {
		name  string
		query string
		// wantHash is whether validation saves a key in the rule
		wantHash bool
	}{
		{name: "short query", query: `key eq "a"`},
		{name: "query just under the length", query: justUnder},
		{name: "query of the length", query: exactly, wantHash: true},
		{name: "long query", query: long, wantHash: true},
		{name: "long jsonlogic query", query: `{"in": [{"var": "key"}, ` + long[len("key in "):] + `]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := validatedFlag(t, svc, tt.query)
			again := validatedFlag(t, svc, strings.Clone(tt.query))
			rule := &(*flg.Rules)[0]

			assert.Equal(t, tt.wantHash, rule.QueryHash != 0)
			assert.Equal(t, rule.QueryHash, (*again.Rules)[0].QueryHash, "two loads of one text have one key")

			asJSON, err := jsonv2.Marshal(flg, jsonkit.Wire())
			require.NoError(t, err)
			assert.NotContains(t, strings.ToLower(string(asJSON)), "hash")

			var decoded flagdef.InternalFlag
			require.NoError(
				t,
				jsonv2.Unmarshal(
					[]byte(`{"targeting":[{"query":"key eq \"a\"","variation":"on","queryHash":7}]}`),
					&decoded, jsonkit.Lenient(),
				),
			)
			assert.Zero(t, (*decoded.Rules)[0].QueryHash, "a key is never read from a configuration")

			assert.True(t, cmp.Equal(flg, again), "two loads of the same flag are the same flag")
			assert.False(t, cmp.Equal(flg, validatedFlag(t, svc, tt.query+" ")))
			runtime.KeepAlive(flg)
			runtime.KeepAlive(again)
		})
	}
}

func TestInternalFlag_IsValid_InvalidQueryHasNoKey(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flg := newFlagWithQueries(idList(200, -1, "") + ` and`)

	require.Error(t, flg.IsValid(svc))
	assert.Zero(t, (*flg.Rules)[0].QueryHash, "an invalid flag must not index its queries")
}

// Two long lists that differ by one id, in several flags and different rule positions, are evaluated with their own
// query by concurrent evaluations.
func TestRule_Evaluate_NearIdenticalLongQueries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		listB     func(n int) string
		name      string
		wantOnlyA string // only in A
		wantOnlyB string // only in B
		n         int
	}{
		{
			name: "20k ids, one id differs, same length", n: 20000,
			listB:     func(n int) string { return idList(n, n/2, "usex-0010000") },
			wantOnlyA: "user-0010000", wantOnlyB: "usex-0010000",
		},
		{
			name: "20k ids, the last id differs, same length", n: 20000,
			listB:     func(n int) string { return idList(n, n-1, "usex-0019999") },
			wantOnlyA: "user-0019999", wantOnlyB: "usex-0019999",
		},
		{
			name: "ids, one id is longer, different length", n: 20000,
			listB:     func(n int) string { return idList(n, n/2, "user-0010000-longer") },
			wantOnlyA: "user-0010000", wantOnlyB: "user-0010000-longer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			listA, listB := idList(tt.n, -1, ""), tt.listB(tt.n)
			require.NotEqual(t, listA, listB)

			flags := []*flagdef.InternalFlag{
				validatedFlag(t, svc, strings.Clone(listA), strings.Clone(listB)),
				validatedFlag(t, svc, strings.Clone(listB), strings.Clone(listA)),
				validatedFlag(t, svc, strings.Clone(listA)),
			}

			rulesA, rulesB := splitRulesByQuery(flags, listA)

			require.Len(t, rulesA, 3)
			require.Len(t, rulesB, 2)

			var wg sync.WaitGroup

			for range 8 {
				wg.Go(func() {
					hammerRules(t, svc, rulesA, rulesB, tt.wantOnlyA, tt.wantOnlyB)
				})
			}

			wg.Wait()
			runtime.KeepAlive(flags)
		})
	}
}

// hammerRules evaluates the ids of the two lists against the rules of both lists, three times over: the rules of a
// list match the id that is only in their list and none of the other list.
func hammerRules(t *testing.T, svc *flagdef.Service, rulesA, rulesB []*flagdef.Rule, onlyA, onlyB string) {
	t.Helper()

	for range 3 {
		for _, r := range rulesA {
			assert.True(t, applies(svc, r, onlyA), "the id of list A must match list A")
			assert.False(t, applies(svc, r, onlyB), "the id of list B must not match list A")
			assert.True(t, applies(svc, r, user0000001))
			assert.False(t, applies(svc, r, nobody))
		}

		for _, r := range rulesB {
			assert.True(t, applies(svc, r, onlyB), "the id of list B must match list B")
			assert.False(t, applies(svc, r, onlyA), "the id of list A must not match list B")
			assert.True(t, applies(svc, r, user0000001))
			assert.False(t, applies(svc, r, nobody))
		}
	}
}

// splitRulesByQuery returns the rules of the flags whose query is listA, and the others.
func splitRulesByQuery(flags []*flagdef.InternalFlag, listA string) ([]*flagdef.Rule, []*flagdef.Rule) {
	var rulesA, rulesB []*flagdef.Rule

	for _, f := range flags {
		for i := range *f.Rules {
			r := &(*f.Rules)[i]
			if r.GetQuery() == listA {
				rulesA = append(rulesA, r)
			} else {
				rulesB = append(rulesB, r)
			}
		}
	}

	return rulesA, rulesB
}

// Every reload changes some queries or keeps them: each flag is evaluated with the query of its own load.
func TestInternalFlag_IsValid_Reloads(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()

	const flags = 10

	// listOf is a list of 200 ids where the first one is the id of the generation and the flag
	idOf := func(gen, f int) string { return fmt.Sprintf("gen-%d-%d", gen, f%3) }
	load := func(gen int) []*flagdef.InternalFlag {
		set := make([]*flagdef.InternalFlag, flags)
		for f := range set {
			set[f] = validatedFlag(t, svc, idList(200, 0, idOf(gen, f)))
		}

		return set
	}

	check := func(set []*flagdef.InternalFlag, gen int) {
		for f, flg := range set {
			r := &(*flg.Rules)[0]
			assert.True(t, applies(svc, r, idOf(gen, f)))
			assert.False(t, applies(svc, r, idOf(gen-1, f)), "stale evaluator of the previous load")
		}
	}

	current := load(0)
	check(current, 0)

	for gen := 1; gen <= 30; gen++ {
		// Even generations reload the same queries, the others change them.
		queriesOf := gen
		if gen%2 == 0 {
			queriesOf = gen - 1
		}

		next := load(queriesOf)
		check(next, queriesOf)
		runtime.KeepAlive(current)

		current = next

		runtime.GC()
	}

	runtime.KeepAlive(current)
}

// Evaluations that run while the flags are reloaded and collected always read the list of their own flag.
func TestInternalFlag_Value_DuringReloads(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	listA, listB := idList(2000, -1, ""), idList(2000, 1000, "usex-0001000")

	var current struct {
		flags []*flagdef.InternalFlag
		mu    sync.RWMutex
	}

	newSet := func(i int) []*flagdef.InternalFlag {
		a, b := listA, listB
		if i%2 == 1 {
			a, b = listB, listA
		}

		return []*flagdef.InternalFlag{validatedFlag(t, svc, strings.Clone(a)), validatedFlag(t, svc, strings.Clone(b))}
	}
	current.flags = newSet(0)

	stop := make(chan struct{})

	var wg sync.WaitGroup

	for range 6 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				current.mu.RLock()
				set := current.flags
				current.mu.RUnlock()
				// Whatever the set, one flag has list A and the other list B.
				for _, f := range set {
					r := &(*f.Rules)[0]
					isA := strings.Contains(r.GetQuery(), "user-0001000")
					assert.Equal(t, isA, applies(svc, r, "user-0001000"))
					assert.Equal(t, !isA, applies(svc, r, "usex-0001000"))
				}
			}
		})
	}

	for i := 1; i <= 20; i++ {
		next := newSet(i)

		current.mu.Lock()
		current.flags = next
		current.mu.Unlock()
		runtime.GC()
	}

	close(stop)
	wg.Wait()
}

// BenchmarkRule_ValidateThenEvaluate measures loading a rule with a query never seen before: validating it, as the
// flag cache does on every configuration load, then evaluating it once.
func BenchmarkRule_ValidateThenEvaluate(b *testing.B) {
	variations := map[string]*any{"on": new(any(true))}
	ctx := ffcontext.NewEvaluationContext(fixtures.UserKeyOne)
	svc := flagdef.NewService()

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		if i%1000 == 0 {
			b.StopTimer()

			svc = flagdef.NewService()

			b.StartTimer()
		}

		r := flagdef.Rule{
			VariationResult: new("on"),
			Query:           new(fmt.Sprintf(`key eq "user-%d"`, i)),
		}
		require.NoError(b, r.IsValid(svc, false, variations))
		_, _ = r.Evaluate(svc, fixtures.UserKeyOne, ctx, "test-flag", false)
	}
}
