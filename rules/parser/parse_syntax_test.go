package parser_test

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	xEqOneAndY = "x eq 1  and y eq 2"
	xEqAB      = `x eq "a  b"`
)

func TestIssue41RuleValidator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		rule    string
		wantErr bool
	}{
		{
			name:    "valid rule",
			rule:    `env eq "pro"`,
			wantErr: false,
		},
		{
			name:    "missing closing parenthesis",
			rule:    `((env eq "pro") and (company eq "my-company")`,
			wantErr: true,
		},
		{
			name:    "invalid extra operator",
			rule:    `env eq "pro" eq "dev"`,
			wantErr: true,
		},
		{
			name:    "no operator",
			rule:    `invalid`,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			if tt.wantErr {
				require.Error(t, err, tt.rule)
				assert.Nil(t, eval)

				return
			}

			require.NoError(t, err, tt.rule)
			assert.NotNil(t, eval)
		})
	}
}

func TestNewEvaluatorRejectsInvalidSyntax(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		rule string
	}{
		{name: "missing closing parenthesis", rule: `((env eq "pro") and (company eq "my-company")`},
		{name: "extra operator", rule: `env eq "pro" eq "dev"`},
		{name: "no operator", rule: `invalid`},
		{name: "leftover tokens", rule: `x eq 1 leftover`},
		{name: "extra closing parenthesis", rule: `(env eq "pro"))`},
		{name: "empty rule", rule: ``},
		{name: "unclosed string", rule: `x eq "abc`},
		{name: "incomplete and", rule: `x eq 1 and`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ev, err := parser.NewEvaluator(tt.rule)
			require.Error(t, err, tt.rule)
			assert.Nil(t, ev)
		})
	}
}

func TestNewEvaluatorWhitespacePolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input obj
		name  string
		rule  string
		want  bool
	}{
		{
			name:  "leading space",
			rule:  ` env eq "pro"`,
			input: obj{fixtures.AttrEnv: fixtures.PlanPro},
			want:  true,
		},
		{
			name:  "trailing CRLF",
			rule:  "env eq \"pro\"\r\n",
			input: obj{fixtures.AttrEnv: fixtures.PlanPro},
			want:  true,
		},
		{
			name:  "CRLF only",
			rule:  "env eq \"pro\"\r",
			input: obj{fixtures.AttrEnv: fixtures.PlanPro},
			want:  true,
		},
		{
			name:  "double space before and evaluates both sides",
			rule:  xEqOneAndY,
			input: obj{"x": 1, "y": 2},
			want:  true,
		},
		{
			name:  "double space before and is not a prefix of the left clause",
			rule:  xEqOneAndY,
			input: obj{"x": 1, "y": 99},
			want:  false,
		},
		{
			name:  "extra spaces around operator",
			rule:  `x eq  1`,
			input: obj{"x": 1},
			want:  true,
		},
		{
			name:  "spaces inside string are preserved",
			rule:  xEqAB,
			input: obj{"x": "a  b"},
			want:  true,
		},
		{
			name:  "leading space, trailing space and CRLF",
			rule:  " env eq \"pro\" \r\n",
			input: obj{fixtures.AttrEnv: fixtures.PlanPro},
			want:  true,
		},
		{
			name:  "spaces inside string are not collapsed",
			rule:  xEqAB,
			input: obj{"x": "a b"},
			want:  false,
		},
		{
			name:  "trailing spaces and newline",
			rule:  "env eq \"pro\"  \n",
			input: obj{fixtures.AttrEnv: fixtures.PlanPro},
			want:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ev, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err, tt.rule)
			result, err := ev.Process(tt.input)
			require.NoError(t, err, tt.rule)
			assert.Equal(t, tt.want, result, tt.rule)
		})
	}
}

func TestEvaluate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		items map[string]any
		name  string
		rule  string
		want  bool
	}{
		{name: "a rule that matches", rule: `x eq 1`, items: map[string]any{"x": 1}, want: true},
		{name: "a rule that does not match", rule: `x eq 1`, items: map[string]any{"x": 2}},
		{name: "a rule that does not parse", rule: `x eq`, items: map[string]any{"x": 1}},
		{name: "a rule that fails to evaluate", rule: `x eq "a"`, items: map[string]any{"x": 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, parser.Evaluate(tt.rule, tt.items))
		})
	}
}

const (
	x2AndY     = `x < 2 and ( y > 4 or z == true )`
	xAEqOneAnd = `x.a eq 1 and x.b.c eq 2`
	xAEqOneOr  = `x.a eq 1 or x.b.c eq 2`
)

func TestNestedObject(t *testing.T) {
	t.Parallel()

	tests := []testCase{
		{
			rule: xAEqOneAnd,
			input: map[string]any{
				"x": map[string]any{
					"a": 1,
					"b": map[string]any{
						"c": 2.0,
					},
				},
			},
			result:   true,
			hasError: false,
		},
		{
			rule: xAEqOneAnd,
			input: map[string]any{
				"x": map[string]any{
					"a": 1,
					"b": map[string]any{
						"c": 2,
					},
				},
			},
			result:   true,
			hasError: false,
		},
		{
			rule: xAEqOneAnd,
			input: map[string]any{
				"x": map[string]any{
					"b": map[string]any{
						"c": 2,
					},
				},
			},
			result:   false,
			hasError: false,
		},
		{
			rule: xAEqOneOr,
			input: map[string]any{
				"x": map[string]any{
					"b": map[string]any{
						"c": 2,
					},
				},
			},
			result:   true,
			hasError: false,
		},
		{
			rule:     xAEqOneOr,
			input:    nil,
			result:   false,
			hasError: false,
		},
		{
			rule:     xAEqOneOr,
			input:    obj{},
			result:   false,
			hasError: false,
		},
		{
			rule:     `x.a eq 1 or x.b.c gt true`,
			input:    obj{},
			result:   false,
			hasError: true,
		},
		{
			rule: `x.a eq 1 or x.b.c gt true`,
			input: map[string]any{
				"x": map[string]any{
					"a": 1,
				},
			},
			result:   true,
			hasError: false,
		},
		{
			rule: `x.b.c gt true or x.a eq 1`,
			input: map[string]any{
				"x": map[string]any{
					"a": 1,
				},
			},
			result:   false,
			hasError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.rule, func(t *testing.T) {
			t.Parallel()

			result, err := eval(tt.rule, tt.input)
			if tt.hasError {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.result, result)
		})
	}
}

func TestIssue42VersionAndLogicalOrder(t *testing.T) {
	t.Parallel()

	input := obj{
		"x": fixtures.UserKeyAbc,
		"y": "11.3.0",
	}
	parenInput := obj{
		"x": "2.2.0",
		"y": "z",
	}
	tests := []testCase{
		{
			rule:     `y gt 11.1.0-0 and not(x IN ["abc","cde","fgh"])`,
			input:    input,
			result:   false,
			hasError: false,
		},
		{
			rule:     `not(x IN ["abc","cde","fgh"]) and y gt 11.1.0-0`,
			input:    input,
			result:   false,
			hasError: false,
		},
		{
			rule:     `y gt 11.1.0-0 and not(x IN ["cde","fgh"])`,
			input:    input,
			result:   true,
			hasError: false,
		},
		{
			rule:     `not(x IN ["cde","fgh"]) and y gt 11.1.0-0`,
			input:    input,
			result:   true,
			hasError: false,
		},
		{
			rule:     `x gt 2.1.0-0 and not(y in ["a", "b", "c"])`,
			input:    parenInput,
			result:   true,
			hasError: false,
		},
		{
			rule:     `(x gt 2.1.0-0) and not(y in ["a", "b", "c"])`,
			input:    parenInput,
			result:   true,
			hasError: false,
		},
		{
			rule:     `((x gt 2.1.0-0) and not(y in ["a", "b", "c"]))`,
			input:    parenInput,
			result:   true,
			hasError: false,
		},
		{
			rule:     `(x gt 2.1.0-0 and not(y in ["a", "b", "c"]))`,
			input:    parenInput,
			result:   true,
			hasError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.rule, func(t *testing.T) {
			t.Parallel()

			result, err := eval(tt.rule, tt.input)
			require.NoError(t, err, tt.rule)
			assert.Equal(t, tt.result, result, tt.rule)
			assert.Equal(t, tt.result, parser.Evaluate(tt.rule, tt.input), tt.rule)
			assert.Equal(t, tt.result, parser.Evaluate(fmt.Sprintf(parenthesizedFormat, tt.rule), tt.input), tt.rule)
		})
	}
}

func TestLogicalExpWithAnd(t *testing.T) {
	t.Parallel()

	tests := []testCase{
		{
			rule: `x eq 1 or y gt 1`,
			input: obj{
				"x": 1,
				"y": 0,
			},
			result:   true,
			hasError: false,
		},
		{
			rule: `x eq 1 and y gt 1`,
			input: obj{
				"x": 1,
				"y": 2,
			},
			result:   true,
			hasError: false,
		},
		{
			rule: `x eq 1 and y gt 1`,
			input: obj{
				"x": 1,
				"y": 1,
			},
			result:   false,
			hasError: false,
		},
		{
			rule: `x eq 1 and not (y gt 1)`,
			input: obj{
				"x": 1,
				"y": 1,
			},
			result:   true,
			hasError: false,
		},
		{
			rule: `x eq 1 and not (y gt 1)`,
			input: obj{
				"x": 1,
				"y": 2,
			},
			result:   false,
			hasError: false,
		},
		{
			rule: `(x eq 1 and y gt 1) and z eq 3`,
			input: obj{
				"x": 1,
				"y": 2,
				"z": 3,
			},
			result:   true,
			hasError: false,
		},
		{
			rule: `(x eq 1 and y gt 1) and z eq 3 or a gt 4`,
			input: obj{
				"x": 1,
				"y": 2,
				"a": 5,
			},
			result:   true,
			hasError: false,
		},
		{
			rule: `(x eq 1 and y gt 1) and (z eq 3 or a gt 4)`,
			input: obj{
				"x": 1,
				"y": 2,
				"a": 5,
			},
			result:   true,
			hasError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.rule, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.result, parser.Evaluate(tt.rule, tt.input), tt.rule)
			assert.Equal(t, tt.result, parser.Evaluate(fmt.Sprintf(parenthesizedFormat, tt.rule), tt.input), tt.rule)
		})
	}
}

func TestLogicalExpWithAndWithExtraSpaces(t *testing.T) {
	t.Parallel()

	tests := []testCase{
		{
			rule: x2AndY,
			input: obj{
				"x": 1,
				"y": 3,
				"z": true,
			},
			result:   true,
			hasError: false,
		},
		{
			rule: x2AndY,
			input: obj{
				"x": 1,
				"y": 3,
			},
			result:   false,
			hasError: false,
		},
		{
			rule: x2AndY,
			input: obj{
				"x": 1,
				"y": 5,
			},
			result:   true,
			hasError: false,
		},
		{
			rule: `x < 2 and ( y > 4 or z == true)`,
			input: obj{
				"x": 1,
				"y": 3,
				"z": true,
			},
			result:   true,
			hasError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.rule, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.result, parser.Evaluate(tt.rule, tt.input), tt.rule)
			assert.Equal(t, tt.result, parser.Evaluate(fmt.Sprintf(parenthesizedFormat, tt.rule), tt.input), tt.rule)
		})
	}
}

const dottedName = "x.y"

var errSomeRandomError = errors.New("some random error")

func TestNestedError(t *testing.T) {
	t.Parallel()

	base := errSomeRandomError
	wrapper := fmt.Errorf("wrapped: %w", nested(base, "a"))

	tests := []struct {
		original error
		err      *parser.NestedError
		wantVals parser.ErrVals
		name     string
		want     string
	}{
		{
			name:     fixtures.NestedKey,
			err:      nested(nested(base, "a"), "b"),
			original: base,
			want:     `{"err":"{\"err\":\"some random error\",\"msg\":\"a\"}","msg":"b"}`,
		},
		{
			name:     "an error wrapping a nested error is the original",
			err:      nested(wrapper, "b"),
			original: wrapper,
			want:     `{"err":"wrapped: {\"err\":\"some random error\",\"msg\":\"a\"}","msg":"b"}`,
		},
		{
			name: "vals",
			err: nested(
				base,
				"m",
			).Set(parser.ErrVals{"attr_path": dottedName, "rule_operand": []int{1, 2}}),
			original: base,
			want:     `{"attr_path":"x.y","err":"some random error","msg":"m","rule_operand":[1,2]}`,
			wantVals: parser.ErrVals{"attr_path": dottedName, "rule_operand": []int{1, 2}},
		},
		{
			name:     "vals named err and msg are overridden",
			err:      nested(base, "m").Set(parser.ErrVals{"err": "e", "msg": "x"}),
			original: base,
			want:     `{"err":"some random error","msg":"m"}`,
			wantVals: parser.ErrVals{"err": "e", "msg": "x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.original, tt.err.Original())

			m := make(map[string]any)
			require.NoError(t, jsonv2.Unmarshal([]byte(tt.err.Error()), &m, jsonkit.Lenient()))
			// concurrent Error calls must not race (run with -race) and
			// must not write to Vals
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					for range 100 {
						assert.Equal(t, tt.want, tt.err.Error())
					}
				})
			}

			wg.Wait()
			assert.Equal(t, tt.wantVals, tt.err.Vals)
		})
	}
}

type panickingStringer struct{}

func (panickingStringer) String() string { panic("wait what") }

// TestEvaluatorProcessPanic checks that a panic of the evaluation, here of a value that the rule renders as a
// string, is an error of the call and leaves no debug error.
func TestEvaluatorProcessPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		items     map[string]any
		name      string
		rule      string
		wantError string
	}{
		{
			name:      "compiled rule",
			rule:      `s eq "x"`,
			items:     map[string]any{"s": panickingStringer{}},
			wantError: waitWhat,
		},
		{
			name:      "in list",
			rule:      `s in ["x", "y"]`,
			items:     map[string]any{"s": panickingStringer{}},
			wantError: waitWhat,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			for range 2 {
				got, debug, processErr := eval.ProcessDebug(tt.items)
				assert.False(t, got)
				require.EqualError(t, processErr, tt.wantError)
				assert.Nil(t, debug)
			}
		})
	}
}

func nested(err error, msg string) *parser.NestedError {
	return &parser.NestedError{Err: err, Msg: msg}
}

// TestEvaluatorSegmentPassesPanic checks that a panic of the evaluation in either pass of a rule with segment terms
// is an error of the call.
func TestEvaluatorSegmentPassesPanic(t *testing.T) {
	t.Parallel()

	items := map[string]any{"s": panickingStringer{}}
	states := []parser.SegmentState{parser.SegmentMember}

	tests := []struct {
		call func(t *testing.T, eval *parser.Evaluator)
		name string
	}{
		{
			name: "first pass",
			call: func(t *testing.T, eval *parser.Evaluator) {
				t.Helper()

				match, reached, err := eval.ProcessUntilSegment(items)
				assert.False(t, match)
				assert.False(t, reached)
				require.EqualError(t, err, waitWhat)
			},
		},
		{
			name: "second pass",
			call: func(t *testing.T, eval *parser.Evaluator) {
				t.Helper()

				match, err := eval.ProcessSegments(items, states)
				assert.Equal(t, parser.MatchUnknown, match)
				require.EqualError(t, err, waitWhat)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(`s eq "x" and k in segment("a")`)
			require.NoError(t, err)

			tt.call(t, eval)
		})
	}
}
