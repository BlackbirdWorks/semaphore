package reference_test

import (
	"testing"

	"github.com/antlr4-go/antlr/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/rules/parser/internal/reference"
)

const (
	xEqOne  = "x eq 1"
	invalid = "Invalid rule"
	xInList = "x in [1, 2]"
	nameKey = "name"
)

// parseTree parses a rule written with single spaces with the generated lexer and parser.
// parsedRule holds the parse tree of a rule.
type parsedRule struct{ tree antlr.ParseTree }

func parseTree(t *testing.T, rule string) parsedRule {
	t.Helper()

	lexer := parser.NewJsonQueryLexer(antlr.NewInputStream(rule))
	lexer.RemoveErrorListeners()

	query := parser.NewJsonQueryParser(antlr.NewCommonTokenStream(lexer, antlr.TokenDefaultChannel))
	query.RemoveErrorListeners()

	return parsedRule{tree: query.Query()}
}

func TestEvaluate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		items         map[string]any
		name          string
		rule          string
		wantErr       string
		wantDebugPart string
		wantMatch     bool
	}{
		{name: "int equal", rule: xEqOne, items: map[string]any{"x": 1}, wantMatch: true},
		{name: "int not equal", rule: xEqOne, items: map[string]any{"x": 2}},
		{name: "int in a list", rule: xInList, items: map[string]any{"x": 2}, wantMatch: true},
		{name: "int not in a list", rule: xInList, items: map[string]any{"x": 3}},
		{name: "float in a list", rule: "x in [1.5, 2.5]", items: map[string]any{"x": 2.5}, wantMatch: true},
		{name: "float greater", rule: "x gt 1.5", items: map[string]any{"x": 2.0}, wantMatch: true},
		{name: "string in a list", rule: `x in ["a", "b"]`, items: map[string]any{"x": "b"}, wantMatch: true},
		{name: "string equal", rule: `name eq "go"`, items: map[string]any{nameKey: "go"}, wantMatch: true},
		{name: "string start", rule: `name sw "g"`, items: map[string]any{nameKey: "go"}, wantMatch: true},
		{name: "string end", rule: `name ew "o"`, items: map[string]any{nameKey: "go"}, wantMatch: true},
		{name: "string contains", rule: `name co "o"`, items: map[string]any{nameKey: "go"}, wantMatch: true},
		{name: "bool equal", rule: "x eq true", items: map[string]any{"x": true}, wantMatch: true},
		{name: "null equal", rule: "x eq null", items: map[string]any{"x": nil}, wantMatch: true},
		{name: "version greater", rule: "v gt 1.2.3", items: map[string]any{"v": "1.3.0"}, wantMatch: true},
		{
			name:      "nested attribute",
			rule:      "a.b eq 1",
			items:     map[string]any{"a": map[string]any{"b": 1}},
			wantMatch: true,
		},
		{name: "present", rule: "x pr", items: map[string]any{"x": 1}, wantMatch: true},
		{name: "not present", rule: "x pr", items: map[string]any{"y": 1}},
		{name: "negated group", rule: "not ( x eq 1 )", items: map[string]any{"x": 2}, wantMatch: true},
		{name: "group", rule: "( x eq 1 )", items: map[string]any{"x": 1}, wantMatch: true},
		{name: "and", rule: "x eq 1 and y eq 2", items: map[string]any{"x": 1, "y": 2}, wantMatch: true},
		{name: "and stops at the first false", rule: "x eq 1 and y eq 2", items: map[string]any{"x": 2, "y": 2}},
		{name: "or", rule: "x eq 1 or y eq 2", items: map[string]any{"x": 2, "y": 2}, wantMatch: true},
		{name: "or stops at the first true", rule: "x eq 1 or y eq 2", items: map[string]any{"x": 1}, wantMatch: true},
		{name: "nil items", rule: xEqOne, wantDebugPart: "Eval operand missing in input object"},
		{
			name: "missing attribute is kept for debugging", rule: xEqOne, items: map[string]any{"y": 1},
			wantDebugPart: "Eval operand missing in input object",
		},
		{
			name: "wrong operand type", rule: xEqOne, items: map[string]any{"x": "s"},
			wantDebugPart: "operands are not the right value type",
		},
		{
			name: "invalid operation is the error of the rule", rule: "x gt true", items: map[string]any{"x": true},
			wantErr:       "Invalid operation on the type",
			wantDebugPart: "Not a valid operation for datatypes",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := reference.Evaluate(parseTree(t, tt.rule).tree, tt.items)

			assert.Equal(t, tt.wantMatch, got.Match)

			if tt.wantErr == "" {
				require.NoError(t, got.Err)
			} else {
				require.ErrorContains(t, got.Err, tt.wantErr)
			}

			if tt.wantDebugPart == "" {
				assert.NoError(t, got.DebugErr)
			} else {
				require.Error(t, got.DebugErr)
				assert.Contains(t, got.DebugErr.Error(), tt.wantDebugPart)
			}
		})
	}
}

func TestEvaluate_NoTree(t *testing.T) {
	t.Parallel()

	got := reference.Evaluate(nil, map[string]any{"x": 1})

	assert.False(t, got.Match)
	assert.EqualError(t, got.Err, invalid)
}

func TestEvaluate_PanicsOnAFailedTypeAssertion(t *testing.T) {
	t.Parallel()

	// the attribute x is not an object, so the path x.y cannot be followed
	assert.PanicsWithValue(t, "interface conversion: int is not map[string]any", func() {
		reference.Evaluate(parseTree(t, "x.y eq 1").tree, map[string]any{"x": 1})
	})
}
