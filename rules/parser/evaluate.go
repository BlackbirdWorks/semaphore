package parser

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"

	"github.com/antlr4-go/antlr/v4"
)

var (
	errInvalidRule  = errors.New("invalid rule")
	errInvalidRule2 = errors.New("Invalid rule") //nolint:staticcheck // ST1005: the text is observable
)

// Evaluator evaluates a single parsed rule against attribute maps.
//
// It is safe for concurrent Process calls. It must not be copied after first
// use: it holds an [atomic.Pointer], and go vet's copylocks
// check flags copies. Each call clears LastDebugErr on entry; once calls
// quiesce it holds the error of the last call to finish (nil if that call was
// clean or panicked). Reset clears it.
type Evaluator struct {
	// lastDebugErr is atomic so concurrent Process calls do not race on it;
	// with concurrent callers it holds the error of whichever call finished last.
	lastDebugErr atomic.Pointer[error]
	root         *node
	rule         string
	terms        []SegmentTerm
}

// NewEvaluator parses and compiles a JSON query rule into an Evaluator. A rule that parses but cannot be compiled is
// refused with an error, so an Evaluator is always compiled; the compiler handles every tree that the grammar makes
// (the tests check that), so that error is a guard and not a path that a rule reaches.
func NewEvaluator(rule string) (ret *Evaluator, retErr error) { //nolint:nonamedreturns // recover sets the result
	// antlr lib has panics for exceptions so we have to put a recover here
	// in the unlikely case there is an exception
	defer func() {
		info := recover()
		if info != nil {
			retErr = recoveredPanicError{info: info}
		}
	}()

	text, hasSegments, err := scanSegments(rule)
	if err != nil {
		return nil, err
	}

	parsed, err := parseRuleText(rule, text)
	if err != nil {
		return nil, err
	}

	evaluator := &Evaluator{rule: rule}

	if hasSegments {
		evaluator.root, evaluator.terms, err = compileSegmentQuery(parsed.tree)
	} else {
		evaluator.root, err = compileQuery(parsed.tree)
	}

	if err != nil {
		return nil, err
	}

	return evaluator, nil
}

// HasSegments reports whether the rule has segment() terms. Such a rule is evaluated by ProcessSegments.
func (e *Evaluator) HasSegments() bool {
	return e.terms != nil
}

// SegmentTerms returns the segment terms of the rule, in the order of the states ProcessSegments reads. The
// result is shared: it must not be modified. It is nil when the rule has no segment term.
func (e *Evaluator) SegmentTerms() []SegmentTerm {
	return e.terms
}

// ProcessUntilSegment is the first pass of a rule with segment terms. It evaluates the rule as Process does (two
// valued, left to right, the short circuit of "and" and "or") and stops at the first segment term it reaches:
// reached is then true and the other results mean nothing; an error met before that term is the error of the rule and
// reached is false. When it returns reached false the rule is decided without
// any membership, and match and err are what Process returns for a rule without segment terms.
//
//nolint:nonamedreturns // recover sets the result
func (e *Evaluator) ProcessUntilSegment(items map[string]any) (match, reached bool, retErr error) {
	e.setDebugErr(nil)

	defer func() {
		info := recover()
		if info != nil {
			match, reached = false, false
			retErr = recoveredPanicError{info: info}

			e.setDebugErr(nil)
		}
	}()

	if e.root == nil {
		return false, false, errInvalidRule2
	}

	state := evalState{item: items}
	result := e.root.evalToSegment(&state)

	e.setDebugErr(state.debugErr)

	// an error met before the first segment term ends the pass: the rule fails as it does without segments, and
	// nothing is looked up
	if state.err != nil {
		return false, false, state.err
	}

	if state.reached {
		e.setDebugErr(nil)

		return false, true, nil
	}

	return result, false, nil
}

// ProcessSegments is the second pass of a rule with segment terms: states[i] is the membership for
// SegmentTerms()[i]. It evaluates the whole rule left to right, three-valued: the result is MatchUnknown when it
// depends on a term whose state is SegmentUnknown. An operand that is reached is evaluated, whatever the state of an
// earlier term, and an error of such an operand is the error of the rule. Like Process, it is safe for concurrent
// use and it never modifies items or states.
//
//nolint:nonamedreturns // recover sets the result
func (e *Evaluator) ProcessSegments(items map[string]any, states []SegmentState) (ret Match, retErr error) {
	e.setDebugErr(nil)

	defer func() {
		info := recover()
		if info != nil {
			retErr = recoveredPanicError{info: info}
			ret = MatchUnknown

			e.setDebugErr(nil)
		}
	}()

	if len(states) != len(e.terms) {
		return MatchUnknown, fmt.Errorf("%w: got %d, want %d", ErrSegmentStates, len(states), len(e.terms))
	}

	if e.root == nil {
		return MatchUnknown, errInvalidRule2
	}

	st := evalState{item: items}
	result := e.root.evalMatch(&st, states)
	e.setDebugErr(st.debugErr)

	if st.err != nil {
		return MatchUnknown, st.err
	}

	return result, nil
}

type parsedRule struct {
	tree antlr.ParseTree
}

// parseRuleText parses text, the rule once its segment() calls are replaced, and names rule in the errors.
func parseRuleText(rule, text string) (parsedRule, error) {
	input := antlr.NewInputStream(normalizeRuleInput(text))
	lex := NewJsonQueryLexer(input)
	errListener := &collectingErrorListener{DefaultErrorListener: antlr.NewDefaultErrorListener()}

	lex.RemoveErrorListeners()
	lex.AddErrorListener(errListener)
	tokens := antlr.NewCommonTokenStream(lex, antlr.TokenDefaultChannel)
	p := NewJsonQueryParser(tokens)
	p.RemoveErrorListeners()
	p.AddErrorListener(errListener)
	tree := p.Query()

	if len(errListener.errs) > 0 {
		return parsedRule{}, fmt.Errorf("%w %q: %s", errInvalidRule, rule, strings.Join(errListener.errs, "; "))
	}

	consumeTrailingWhitespace(tokens)

	if tokens.LA(1) != antlr.TokenEOF {
		return parsedRule{}, fmt.Errorf("%w %q: unexpected input %q", errInvalidRule, rule, tokens.LT(1).GetText())
	}

	return parsedRule{tree: tree}, nil
}

// Reset clears the last debug error recorded by the evaluator.
func (e *Evaluator) Reset() {
	e.lastDebugErr.Store(nil)
}

// LastDebugErr returns the last debug error recorded by the evaluator, or nil if there is none.
func (e *Evaluator) LastDebugErr() error {
	if p := e.lastDebugErr.Load(); p != nil {
		return *p
	}

	return nil
}

// Process evaluates items against the rule.
//
//nolint:nonamedreturns // recover sets the result
func (e *Evaluator) Process(items map[string]any) (ret bool, retErr error) {
	e.setDebugErr(nil)
	// antlr lib has panics for exceptions so we have to put a recover here
	// in the unlikely case there is an exception
	defer func() {
		info := recover()
		if info != nil {
			retErr = recoveredPanicError{info: info}
			ret = false
			// a call that panics has no debug error, even if an overlapping
			// call stored its own after this one started
			e.setDebugErr(nil)
		}
	}()

	if e.terms != nil {
		return false, ErrSegmentsNotResolved
	}

	var (
		result bool
		err    error
	)

	switch {
	case e.root != nil:
		st := evalState{item: items}
		result = e.root.eval(&st)
		err = st.err
		e.setDebugErr(st.debugErr)
	default:
		err = errInvalidRule2
	}

	if err != nil {
		return false, err
	}

	return result, nil
}

func (e *Evaluator) setDebugErr(err error) {
	if err == nil {
		// load first so concurrent clean calls on a shared evaluator only
		// read the shared cache line instead of all writing to it
		if e.lastDebugErr.Load() != nil {
			e.lastDebugErr.Store(nil)
		}

		return
	}

	box := err
	e.lastDebugErr.Store(&box)
}

// TreeResult is what EvaluateTree returns.
type TreeResult struct {
	// Err is the error of the rule.
	Err error
	// DebugErr is the error that the rule recorded for debugging, with the values that it was evaluated on.
	DebugErr error
	// Match is the result of the rule: false when Err is set.
	Match bool
}

// EvaluateTree evaluates a parse tree of the grammar against items by walking it with the visitor. It is the
// reference evaluator of the grammar, which the tests compare the compiled rules with. It does not recover from
// the panics of the antlr runtime.
func EvaluateTree(tree antlr.ParseTree, items map[string]any) TreeResult {
	visitor := NewJSONQueryVisitorImpl(items)
	result := visitor.Visit(tree)

	if result == nil || visitor.err != nil {
		return TreeResult{Err: visitor.err, DebugErr: visitor.debugErr}
	}

	return TreeResult{Match: assertBool(result), Err: visitor.err, DebugErr: visitor.debugErr}
}

// Evaluate reports whether the rule matches the items, and false if the rule does not compile.
func Evaluate(rule string, items map[string]any) bool {
	ev, err := NewEvaluator(rule)
	if err != nil {
		return false
	}

	result, _ := ev.Process(items)

	return result
}

// recoveredPanicError is the error of a panic that the antlr runtime raised, in place of an error.
type recoveredPanicError struct{ info any }

func (e recoveredPanicError) Error() string { return fmt.Sprintf("%q", e.info) }

// The assert functions return v as the type they name. A mismatch is a bug of the evaluator, not a bad rule: they
// panic, and the recover of the evaluation reports it as an error, as the unchecked type assertion they replace did.

func assertBool(v any) bool {
	res, ok := v.(bool)
	if !ok {
		panicConversion(v, "bool")
	}

	return res
}

func assertString(v any) string {
	res, ok := v.(string)
	if !ok {
		panicConversion(v, "string")
	}

	return res
}

func assertMap(v any) map[string]any {
	res, ok := v.(map[string]any)
	if !ok {
		panicConversion(v, "map[string]any")
	}

	return res
}

func assertInts(v any) []int {
	return assertSlice[int](v)
}

func assertFloats(v any) []float64 {
	return assertSlice[float64](v)
}

func assertStrings(v any) []string {
	return assertSlice[string](v)
}

func assertSlice[E any](v any) []E {
	res, ok := v.([]E)
	if !ok {
		panicConversion(v, reflect.TypeFor[[]E]().String())
	}

	return res
}

func panicConversion(v any, want string) {
	panic(fmt.Sprintf("interface conversion: %T is not %s", v, want))
}
