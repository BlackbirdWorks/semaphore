package parser_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/antlr4-go/antlr/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/rules/parser/internal/reference"
)

// parseTree parses a rule that is already written with single spaces, with the generated lexer and parser.
// parsedRule is the parse tree of a rule.
type parsedRule struct{ tree antlr.ParseTree }

func parseTree(tb testing.TB, rule string) parsedRule {
	tb.Helper()

	listener := &lexErrorCounter{DefaultErrorListener: antlr.NewDefaultErrorListener()}
	lexer := parser.NewJsonQueryLexer(antlr.NewInputStream(rule))
	lexer.RemoveErrorListeners()
	lexer.AddErrorListener(listener)

	tokens := antlr.NewCommonTokenStream(lexer, antlr.TokenDefaultChannel)
	query := parser.NewJsonQueryParser(tokens)
	query.RemoveErrorListeners()
	query.AddErrorListener(listener)

	tree := query.Query()

	require.Zero(tb, listener.errs, "syntax errors in %q", rule)

	return parsedRule{tree: tree}
}

// visitorProcess runs a tree through the ANTLR visitor, as Evaluator.Process did before rules were compiled.
//
//nolint:nonamedreturns // recover sets the result
func visitorProcess(rule parsedRule, items map[string]any) (ret bool, retErr, debugErr error) {
	defer func() {
		if info := recover(); info != nil {
			retErr = recoveredPanicError{info: info}
			ret = false
		}
	}()

	res := reference.Evaluate(rule.tree, items)

	return res.Match, res.Err, res.DebugErr
}

// recoveredPanicError is the error of a panic of the antlr runtime, as the evaluator reports it.
type recoveredPanicError struct{ info any }

func (e recoveredPanicError) Error() string { return fmt.Sprintf("%q", e.info) }

// assertAgreesWithVisitor checks, for each input, that a fresh evaluator (its first call compiles the rule) and a
// reused one return what the visitor returns for the rule: the result, the error and the debug error. A rule that
// does not parse never reaches Process and is skipped. With alsoEvaluate, parser.Evaluate is compared too.
func assertAgreesWithVisitor(t *testing.T, rule string, inputs []map[string]any, alsoEvaluate bool) {
	t.Helper()

	repeated, err := parser.NewEvaluator(rule)
	if err != nil {
		// every rule that parses compiles: the compiler is what evaluates it, there is no other path
		require.NotErrorIs(t, err, parser.ErrNotCompiled, "a rule that parses must compile: %q", rule)

		return
	}

	// the grammar reads one space between tokens, which the evaluator makes of the blanks of a rule
	tree := parseTree(t, strings.Join(strings.Fields(rule), " "))

	for i, input := range inputs {
		wantRet, wantErr, wantDebug := visitorProcess(tree, input)

		fresh, freshErr := parser.NewEvaluator(rule)
		require.NoError(t, freshErr)

		for name, eval := range map[string]*parser.Evaluator{"fresh": fresh, "repeated": repeated} {
			gotRet, gotDebug, gotErr := eval.ProcessDebug(input)
			assert.Equal(t, wantRet, gotRet, "%.80q input %d %v (%s): result", rule, i, input, name)
			assert.Equal(t, errString(wantErr), errString(gotErr), "%.80q input %d %v (%s): err", rule, i, input, name)
			assert.Equal(t, errString(wantDebug), debugString(gotDebug),
				"%.80q input %d %v (%s): debug err", rule, i, input, name)
		}

		if alsoEvaluate {
			assert.Equal(t, wantRet, parser.Evaluate(rule, input), "%.80q input %d: Evaluate", rule, i)
		}
	}
}

// errString renders err, tolerating the existing InvalidOperandError.Error
// panic on a nil operand so both implementations can still be compared.
// debugString renders the debug error of ProcessDebug as errString renders an error: "<nil>" for none.
func debugString(debug *parser.NestedError) string {
	if debug == nil {
		return "<nil>"
	}

	return errString(debug)
}

func errString(err error) (s string) { //nolint:nonamedreturns // recover sets the result
	defer func() {
		if info := recover(); info != nil {
			s = fmt.Sprintf("Error() panicked: %v", info)
		}
	}()

	if err == nil {
		return "<nil>"
	}

	return err.Error()
}

// TestEvaluatorProcess covers Process. Each case is a self-contained,
// table-driven check; they are grouped here so Process has one test.
