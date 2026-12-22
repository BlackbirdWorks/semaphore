package flagdef_test

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/diegoholiveira/jsonlogic/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/internalerror"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	dspName      = "dsp"
	tagsName     = "tags"
	ttd          = "ttd"
	noError      = `{"!": [{"var": "missing"}]}`
	pIsNull      = `{"==": [{"var": "p"}, null]}`
	jsonNull     = "null"
	jsonlogicTwo = "jsonlogic-2"
)

type (
	namedBool   bool
	namedString string
	namedMap    map[string]any
)

type normalizeStruct struct {
	Name string `json:"name"`
}

type marshalerValue struct{ n int }

type unmarshalableValue struct{}

func (m marshalerValue) MarshalJSON() ([]byte, error) {
	got, err := json.Marshal(map[string]int{"n": m.n}, jsonkit.Wire())
	if err != nil {
		return got, fmt.Errorf("marshal: %w", err)
	}

	return got, nil
}

func (unmarshalableValue) MarshalJSON() ([]byte, error) { return nil, assert.AnError }

// matches is whether a rule with the query applies to the context.
func matches(tb testing.TB, svc *flagdef.Service, query string, ctx ffcontext.Context) bool {
	tb.Helper()

	rule := flagdef.Rule{Query: &query, VariationResult: new("A")}

	got, err := rule.Evaluate(svc, ctx.GetKey(), ctx, fixtures.FlagKeyBare, false)
	if err != nil {
		var notApply *internalerror.RuleNotApplyError
		require.ErrorAs(tb, err, &notApply)

		return false
	}

	return got == "A"
}

// applyReference is jsonlogic.Apply on the JSON form of the context, which is how the query was evaluated before
// the data of the context was built without a JSON round trip.
func applyReference(tb testing.TB, query string, ctx ffcontext.Context) bool {
	tb.Helper()

	strCtx, err := json.Marshal(evalcore.ContextToMap(ctx), jsonkit.Wire())
	if err != nil {
		return false
	}

	var result bytes.Buffer
	if jsonlogic.Apply(strings.NewReader(query), bytes.NewReader(strCtx), &result) != nil {
		return false
	}

	switch strings.TrimSpace(result.String()) {
	case "false", jsonNull, `""`, "0", "[]":
		return false
	default:
		return true
	}
}

func jsonLogicContexts() []ffcontext.Context {
	return []ffcontext.Context{
		ffcontext.NewEvaluationContext(fixtures.UserKeyAbc),
		ffcontext.NewEvaluationContextBuilder("def").
			AddCustom(dspName, ttd).AddCustom("floor", 1.2).
			AddCustom(tagsName, []any{"a", "b"}).
			AddCustom("orgs", []any{map[string]any{"id": 1}}).
			AddCustom(fixtures.AttrPlan, map[string]any{"cat": []any{"enter", "prise"}}).
			Build(),
		ffcontext.NewEvaluationContextBuilder("ghi").AddCustom("floor", 0).AddCustom(tagsName, []any{}).Build(),
	}
}

// TestRule_Evaluate_JSONLogic checks that a JsonLogic query gives the answer of jsonlogic.Apply, for the three
// contexts of jsonLogicContexts (a user with no attributes, with attributes, with zero values).
func TestRule_Evaluate_JSONLogic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		query string
		want  [3]bool
	}{
		{query: `{"==": [{"var": "key"}, "abc"]}`, want: [3]bool{true, false, false}},
		{
			query: `{"and": [{"in": [{"var": "dsp"}, ["ttd", "dv360"]]}, {">": [{"var": "floor"}, 0.5]}]}`,
			want:  [3]bool{false, true, false},
		},
		{
			query: `{"or": [{"==": [{"var": "anonymous"}, true]}, {"!": {"var": "missing"}}]}`,
			want:  [3]bool{true, true, true},
		},
		{query: `{"cat": ["t", "r", "u", "e"]}`, want: [3]bool{true, true, true}},
		{query: `{"var": "floor"}`, want: [3]bool{false, true, false}},
		{query: `{"var": "plan"}`, want: [3]bool{false, true, false}},
		{query: `{"-": [{"var": "floor"}, {"var": "floor"}]}`, want: [3]bool{false, false, false}},
		{query: `{"filter": [{"var": "tags"}, {"==": [{"var": ""}, "b"]}]}`, want: [3]bool{false, true, false}},
		{query: `{"filter": [{"var": "tags"}, {"==": [{"var": ""}, "z"]}]}`, want: [3]bool{false, false, false}},
		{
			query: `{"some": [{"var": "orgs"}, {"==": [{"var": "plan"}, "enterprise"]}]}`,
			want:  [3]bool{false, false, false},
		},
		{query: `{"all": [{"var": "tags"}, {"!=": [{"var": ""}, ""]}]}`, want: [3]bool{false, true, false}},
		{query: `{"merge": [{"var": "tags"}, ["x"]]}`, want: [3]bool{true, true, true}},
		{query: `{"if": [{"<": [{"var": "floor"}, 1]}, "", "yes"]}`, want: [3]bool{false, true, false}},
		{query: `{"substr": [{"var": "key"}, 0, 0]}`, want: [3]bool{false, false, false}},
		{query: `{"xxx": [{"var": "key"}, "abc"]}`, want: [3]bool{false, false, false}},
		{query: `{"/": [1, {"var": "floor"}]}`, want: [3]bool{false, true, false}},
		{query: `{"/": [0, {"var": "floor"}]}`, want: [3]bool{false, false, false}},
		{query: `{"merge": [[{"/": [1, {"var": "floor"}]}]]}`, want: [3]bool{false, true, false}},
		{query: `{"if": [true, {"nested": {"/": [1, {"var": "floor"}]}}, false]}`, want: [3]bool{false, false, false}},
		{query: `{"map": [{"var": "tags"}, {"/": [1, 0]}]}`, want: [3]bool{false, false, false}},
		{query: `{"*": [-1, 0]}`, want: [3]bool{true, true, true}},
		{query: `{"+": [0.5, 0.5]}`, want: [3]bool{true, true, true}},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			got := [3]bool{}

			for i, ctx := range jsonLogicContexts() {
				got[i] = matches(t, svc, tt.query, ctx)
				assert.Equal(t, applyReference(t, tt.query, ctx), got[i], "jsonlogic.Apply, context %d", i)
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

// TestRule_Evaluate_JSONLogicData checks that the data a JsonLogic query reads is what the JSON round trip of the
// context gives (what was done before the fast path), including when that round trip fails: the rule does not apply.
// noError is a query that applies on any context that can be read.
func TestRule_Evaluate_JSONLogicData(t *testing.T) {
	t.Parallel()

	cyclicMap := map[string]any{}
	cyclicMap["self"] = cyclicMap
	cyclicSlice := []any{nil}
	cyclicSlice[0] = cyclicSlice

	var nilPtr *normalizeStruct

	deep := any("leaf")
	for range 5000 { // deeper than the fast path goes, but not a cycle
		deep = []any{deep}
	}

	tests := []struct {
		custom map[string]any
		name   string
		query  string
		want   bool
	}{
		{
			name: "nil map", custom: map[string]any{"p": map[string]any(nil)},
			query: pIsNull, want: true,
		},
		{name: "nil slice", custom: map[string]any{"p": []any(nil)}, query: pIsNull, want: true},
		{
			name:   "empty map and slice",
			custom: map[string]any{"m": map[string]any{}, "s": []any{}},
			query:  noError,
			want:   true,
		},
		{
			name: "nil map and slice nested",
			custom: map[string]any{"p": map[string]any{
				"m": map[string]any(nil), "s": []any{[]any(nil), map[string]any(nil)},
			}},
			query: `{"==": [{"var": "p.m"}, null]}`, want: true,
		},
		{
			name:   "nil typed slices",
			custom: map[string]any{"s": []string(nil), "i": []int(nil), "b": []byte(nil)},
			query:  `{"==": [{"var": "s"}, null]}`, want: true,
		},
		{
			name:   "typed nil pointer",
			custom: map[string]any{"p": nilPtr},
			query:  pIsNull,
			want:   true,
		},
		{
			name: "nested structs",
			custom: map[string]any{"s": struct {
				A normalizeStruct
				B *normalizeStruct
				C []normalizeStruct
			}{C: []normalizeStruct{{Name: "x"}}}},
			query: `{"==": [{"var": "s.C.0.name"}, "x"]}`, want: true,
		},
		{
			name:   "jsonkit.Number",
			custom: map[string]any{"n": jsonkit.Number("12.50"), "l": jsonkit.Number("123456789012345678901")},
			query:  `{"==": [{"var": "n"}, 12.5]}`, want: true,
		},
		{
			name:   "time.Time",
			custom: map[string]any{"t": time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)},
			query:  `{"==": [{"var": "t"}, "2024-01-02T03:04:05.000000006Z"]}`, want: true,
		},
		{
			name:   "[]byte",
			custom: map[string]any{"b": []byte("hello")},
			query:  `{"==": [{"var": "b"}, "aGVsbG8="]}`,
			want:   true,
		},
		{
			name: "custom MarshalJSON", custom: map[string]any{"m": marshalerValue{n: 3}},
			query: `{"==": [{"var": "m.n"}, 3]}`, want: true,
		},
		{name: "MarshalJSON error", custom: map[string]any{"m": unmarshalableValue{}}, query: noError},
		{name: "not a number", custom: map[string]any{"f": math.NaN()}, query: noError},
		{name: "+Inf", custom: map[string]any{"f": math.Inf(1)}, query: noError},
		{name: "-Inf nested", custom: map[string]any{"f": []any{math.Inf(-1)}}, query: noError},
		{
			name: "float32", custom: map[string]any{"f": float32(0.1), "g": float32(16777217)},
			query: `{"==": [{"var": "f"}, 0.1]}`, want: true,
		},
		{
			name:   "int64 above 2^53",
			custom: map[string]any{"i": int64(1<<53 + 1), "j": int64(math.MaxInt64), "k": int64(math.MinInt64)},
			query:  `{"==": [{"var": "i"}, 9007199254740992]}`, want: true,
		},
		{
			name:   "uint64",
			custom: map[string]any{"u": uint64(math.MaxUint64), "v": uint64(1<<53 + 1)},
			query:  `{">": [{"var": "u"}, 1.8e19]}`, want: true,
		},
		{
			name: "extremes",
			custom: map[string]any{
				"z": math.Copysign(0, -1), "max": math.MaxFloat64, "min": math.SmallestNonzeroFloat64,
			},
			query: `{"==": [{"var": "max"}, 1.7976931348623157e308]}`, want: true,
		},
		{
			name: "map with int keys", custom: map[string]any{"m": map[int]string{2: "b", 1: "a"}},
			query: `{"==": [{"var": "m.1"}, "a"]}`, want: true,
		},
		{name: "map with interface keys", custom: map[string]any{"m": map[any]any{"a": 1}}, query: noError, want: true},
		{
			name: "map[string]string", custom: map[string]any{"m": map[string]string{"a": "b"}},
			query: `{"==": [{"var": "m.a"}, "b"]}`, want: true,
		},
		{
			name: "named map type", custom: map[string]any{"m": namedMap{"a": 1}},
			query: `{"==": [{"var": "m.a"}, 1]}`, want: true,
		},
		{
			name: "invalid UTF-8 in a string", custom: map[string]any{"s": "a\xffb"},
			query: "{\"==\": [{\"var\": \"s\"}, \"a\ufffdb\"]}", want: true,
		},
		{
			name: "invalid UTF-8 in a key", custom: map[string]any{"m": map[string]any{"a\xffb": 1}},
			query: "{\"==\": [{\"var\": \"m.a\ufffdb\"}, 1]}", want: true,
		},
		{
			name: "unicode and html characters", custom: map[string]any{"s": "é <>&\"\\ \x00"},
			query: `{"==": [{"var": "s"}, "é <>&\"\\ \u0000"]}`, want: true,
		},
		{name: "channel", custom: map[string]any{"c": make(chan int)}, query: noError},
		{name: "cyclic map", custom: map[string]any{"c": cyclicMap}, query: noError},
		{name: "cyclic slice", custom: map[string]any{"c": cyclicSlice}, query: noError},
		{name: "very deep slice", custom: map[string]any{"d": deep}, query: noError, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).Build()
			for k, v := range tt.custom {
				ctx.AddCustomAttribute(k, v)
			}

			assert.Equal(t, tt.want, matches(t, flagdef.NewService(), tt.query, ctx))
			assert.Equal(t, tt.want, applyReference(t, tt.query, ctx), "jsonlogic.Apply on the JSON of the context")
		})
	}
}

// TestRule_Evaluate_JSONLogicResult checks which results of a query make the rule apply: false, null, "", 0, [] and
// the values that encode to them are falsy, as in the JsonLogic specification.
func TestRule_Evaluate_JSONLogicResult(t *testing.T) {
	t.Parallel()

	isFalse, isTrue, empty := false, true, ""

	tests := []struct {
		result any
		name   string
		want   bool
	}{
		{name: "infinity", result: math.Inf(1)},
		{name: "not a number", result: math.NaN()},
		{name: "infinity in an array", result: []any{true, math.Inf(-1)}},
		{name: "not a number in an object", result: map[string]any{"a": map[string]any{"b": math.NaN()}}},
		{name: "nil slice", result: []any(nil)},
		{name: "nil map", result: map[string]any(nil)},
		{name: "*bool false", result: &isFalse},
		{name: "named bool false", result: namedBool(false)},
		{name: "*string empty", result: &empty},
		{name: "named string empty", result: namedString("")},
		{name: "raw false", result: jsontext.Value("false")},
		{name: "*bool true", result: &isTrue, want: true},
		{name: "named bool true", result: namedBool(true), want: true},
		{name: "named string", result: namedString("x"), want: true},
		{name: "raw 1", result: jsontext.Value("1"), want: true},
		{name: "non-empty slice", result: []any{"a"}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			operator := "semaphore_test_" + strings.ReplaceAll(tt.name, " ", "_")
			jsonlogic.AddOperator(operator, func(_, _ any) any { return tt.result })

			query := `{"` + operator + `": []}`
			ctx := ffcontext.NewEvaluationContext(fixtures.UserKeyAbc)

			assert.Equal(t, tt.want, matches(t, flagdef.NewService(), query, ctx))
		})
	}
}

// TestRule_Evaluate_JSONLogicConcurrent evaluates the same queries from many goroutines on one Service.
func TestRule_Evaluate_JSONLogicConcurrent(t *testing.T) {
	t.Parallel()

	query := `{"and": [{"in": [{"var": "dsp"}, ["ttd", "dv360"]]}, ` +
		`{"some": [{"var": "tags"}, {"==": [{"var": ""}, "b"]}]}]}`
	svc := flagdef.NewService()

	runParallel(200, func(i int) {
		dsp := []string{ttd, "xandr"}[i%2]
		ctx := ffcontext.NewEvaluationContextBuilder("k").
			AddCustom(dspName, dsp).
			AddCustom(tagsName, []any{"a", "b"}).
			Build()

		assert.Equal(t, dsp == ttd, matches(t, svc, query, ctx))
	})
}

func FuzzRule_Evaluate_JSONLogic(f *testing.F) {
	ctx := `{"dsp": "ttd", "floor": 1.2, "tags": ["a", "b"], "orgs": [{"plan": "enterprise"}]}`
	for _, query := range []string{
		varKeyAbc,
		`{"and": [{"in": [{"var": "dsp"}, ["ttd", "dv360"]]}, {">": [{"var": "floor"}, 0.5]}]}`,
		`{"some": [{"var": "orgs"}, {"==": [{"var": "plan"}, "enterprise"]}]}`,
		`{"/": [1, {"var": "floor"}]}`,
		`{"merge": [{"var": "tags"}, ["x"]]}`,
	} {
		f.Add(query, ctx)
	}

	f.Fuzz(func(t *testing.T, query, ctxJSON string) {
		var attributes map[string]any
		if json.Unmarshal([]byte(ctxJSON), &attributes, jsonkit.Lenient()) != nil {
			return
		}

		rule := flagdef.Rule{Query: &query}
		if rule.GetQueryFormat() != flagdef.JSONLogicQueryFormat {
			return
		}

		evalCtx := evalcore.ConvertEvaluationCtxFromRequest(fixtures.MetadataKey, attributes)
		assert.Equal(
			t,
			applyReference(t, rule.GetTrimmedQuery(), evalCtx),
			matches(t, flagdef.NewService(), query, evalCtx),
		)
	})
}

func BenchmarkRule_Evaluate_JSONLogic(b *testing.B) {
	query := `{"and": [{"in": [{"var": "dsp"}, ["ttd", "dv360"]]}, {"==": [{"var": "inventory"}, "web"]}]}`
	ctx := ffcontext.NewEvaluationContextBuilder("request-1").
		AddCustom(dspName, ttd).
		AddCustom("inventory", "web").
		Build()

	b.Run("jsonlogic.Apply", func(b *testing.B) {
		b.ReportAllocs()

		for b.Loop() {
			strCtx, marshalErr := json.Marshal(evalcore.ContextToMap(ctx), jsonkit.Wire())
			require.NoError(b, marshalErr)

			var result bytes.Buffer

			//nolint:errcheck // benchmark measures steady-state call
			_ = jsonlogic.Apply(strings.NewReader(query), bytes.NewReader(strCtx), &result)
		}
	})
	b.Run("cached", func(b *testing.B) {
		svc := flagdef.NewService()
		rule := flagdef.Rule{Query: &query, VariationResult: new("A")}

		b.ReportAllocs()

		for b.Loop() {
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = rule.Evaluate(svc, "request-1", ctx, fixtures.FlagKeyBare, false)
		}
	})
}
