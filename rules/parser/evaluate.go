package parser

import (
	"errors"
	"fmt"
	"reflect"
	"sync"

	"github.com/antlr4-go/antlr/v4"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/attrstack"
)

// quoteChars is the number of characters of the quotes around a string literal.
const quoteChars = 2

var (
	errInvalidRule  = errors.New("invalid rule")
	errInvalidRule2 = errors.New("Invalid rule") //nolint:staticcheck // ST1005: the text is observable
)

// errNilSource is what a nil Source gets from the entry points that return the recovered panic of a call: the error
// that the nil dereference gave there, with the same text, found without the copy of the Source panicking first.
var errNilSource error = recoveredPanicError{info: "runtime error: invalid memory address or nil pointer dereference"}

// Source is the top level of the attributes that a rule reads: Attribute returns the value of a name, nil when there is
// none. A nested value is a map[string]any. A Source is a concrete struct, so an evaluation reads it with no interface
// call and no heap allocation for it. Its methods take a pointer: the targeting key is boxed on its first read, and the
// box is kept for the other rules that read it. A Source is therefore used by one caller at a time (Attrs is only read,
// and may be shared by the Sources of concurrent callers).
type Source struct {
	// Attrs is the map that a name is read from.
	Attrs map[string]any
	// keyBox is Key as a value of any, made by the first read of the key.
	keyBox any
	// Box, when set, holds the box of Key for every Source that shares it (the flags of one request): the key is boxed
	// at most once for all of them, by the first that reads it. The Sources that share a Box have the same Key.
	Box *KeyBox
	// Key is what "key" and "targetingKey" are, when Reserved.
	Key string
	// Anonymous is what "anonymous" is, when Reserved.
	Anonymous bool
	// Reserved says that "key", "targetingKey" and "anonymous" are Key and Anonymous, not what Attrs holds.
	Reserved bool

	keyBoxed bool
}

// KeyBox is the key of a request as a value of any, made when the first rule reads it and shared by the Sources that
// point at it. The zero value is ready to use, and it is safe for concurrent use.
type KeyBox struct {
	value any
	once  sync.Once
}

// Evaluator evaluates a single parsed rule against attribute maps.
//
// It is safe for concurrent Process calls: a call writes nothing to the evaluator, and the debug error of a call is a
// result of that call, see ProcessDebug.
type Evaluator struct {
	root  *node
	rule  string
	terms []SegmentTerm
	// spill is the entries that the attribute stack of an evaluation holds beyond the inline ones, for the longest
	// path of the rule: the stack reserves them at once.
	spill int
}

type parsedRule struct {
	tree antlr.ParseTree
}

// recoveredPanicError is the error of a panic that the antlr runtime raised, in place of an error.
type recoveredPanicError struct{ info any }

func (b *KeyBox) get(key string) any {
	b.once.Do(func() { b.value = key })

	return b.value
}

// MapSource is the Source of a map.
func MapSource(m map[string]any) Source { return Source{Attrs: m} }

// Attribute returns the value of name.
func (s *Source) Attribute(name string) any {
	if s.Reserved {
		return s.reservedAttribute(name)
	}

	return s.Attrs[name]
}

// reservedAttribute is Attribute of a Source whose key and anonymous flag are reserved names. It is a method of its
// own so that Attribute stays small enough to be inlined.
func (s *Source) reservedAttribute(name string) any {
	switch name {
	case "anonymous":
		return s.Anonymous
	case "key", "targetingKey":
		if s.Box != nil {
			return s.Box.get(s.Key)
		}

		if !s.keyBoxed {
			s.keyBox, s.keyBoxed = s.Key, true
		}

		return s.keyBox
	}

	return s.Attrs[name]
}

// keepKeyBox keeps the box of the key that the evaluation made in its copy of the Source, for the next evaluation.
func (s *Source) keepKeyBox(st *evalState) {
	s.keyBox, s.keyBoxed = st.src.keyBox, st.src.keyBoxed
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

	err := checkLength(rule)
	if err != nil {
		return nil, err
	}

	text, hasSegments, err := scanSegments(rule)
	if err != nil {
		return nil, err
	}

	parsed, err := parseRuleText(rule, text)
	if err != nil {
		return nil, err
	}

	evaluator := &Evaluator{rule: rule}

	var maxPath int

	if hasSegments {
		maxPath, err = evaluator.compileSegmentQuery(parsed.tree)
	} else {
		evaluator.root, maxPath, err = compileQuery(parsed.tree)
	}

	if err != nil {
		return nil, err
	}

	// a path of n segments pushes n-1 entries
	evaluator.spill = max(maxPath-1-attrstack.Inline, 0)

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
func (e *Evaluator) ProcessUntilSegment(items map[string]any) (bool, bool, error) {
	var state evalState

	state.src.Attrs = items

	return e.runUntilSegment(&state)
}

// ProcessUntilSegmentSource is ProcessUntilSegment over a Source.
func (e *Evaluator) ProcessUntilSegmentSource(src *Source) (bool, bool, error) {
	if src == nil {
		return false, false, e.nilSourceError(nil, false)
	}

	var state evalState

	state.src = *src

	match, reached, err := e.runUntilSegment(&state)
	src.keepKeyBox(&state)

	return match, reached, err
}

// ProcessSegments is the second pass of a rule with segment terms: states[i] is the membership for
// SegmentTerms()[i]. It evaluates the whole rule left to right, three-valued: the result is MatchUnknown when it
// depends on a term whose state is SegmentUnknown. An operand that is reached is evaluated, whatever the state of an
// earlier term, and an error of such an operand is the error of the rule. Like Process, it is safe for concurrent
// use and it never modifies items or states.
func (e *Evaluator) ProcessSegments(items map[string]any, states []SegmentState) (Match, error) {
	var state evalState

	state.src.Attrs = items

	return e.runSegments(&state, states)
}

// ProcessSegmentsSource is ProcessSegments over a Source.
func (e *Evaluator) ProcessSegmentsSource(src *Source, states []SegmentState) (Match, error) {
	if src == nil {
		return MatchUnknown, e.nilSourceError(states, true)
	}

	var state evalState

	state.src = *src

	match, err := e.runSegments(&state, states)
	src.keepKeyBox(&state)

	return match, err
}

// parseRuleText parses text, the rule once its segment() calls are replaced, and names rule in the errors. The lexer
// runs once, to the end, with the limits checked on each token (see [readTokens]); the parser then reads the tokens
// that the lexer made. The first lexer or parser error ends the work.
func parseRuleText(rule, text string) (parsedRule, error) {
	text = normalizeRuleInput(text)
	listener := &firstErrorListener{DefaultErrorListener: antlr.NewDefaultErrorListener(), rule: rule, text: text}

	var (
		tree   antlr.ParseTree
		tokens *antlr.CommonTokenStream
	)

	err := stoppable(func() error {
		lex := NewJsonQueryLexer(antlr.NewInputStream(text))
		lex.RemoveErrorListeners()
		lex.AddErrorListener(listener)

		var err error

		tokens, err = readTokens(lex)
		if err != nil {
			return err
		}

		p := NewJsonQueryParser(tokens)
		p.RemoveErrorListeners()
		p.AddErrorListener(listener)

		tree = p.Query()

		return nil
	})
	if err != nil {
		return parsedRule{}, err
	}

	consumeTrailingWhitespace(tokens)

	if tokens.LA(1) != antlr.TokenEOF {
		tok := tokens.LT(1)

		return parsedRule{}, fmt.Errorf("%w %s: unexpected input %q", errInvalidRule,
			listener.excerpt(tok.GetLine(), tok.GetColumn()), clip(tok.GetText()))
	}

	return parsedRule{tree: tree}, nil
}

// stoppable runs action and returns its error, or the error of the [stopSignal] that stops it. A panic of another kind
// goes on.
func stoppable(action func() error) error {
	var stopped error

	func() {
		defer func() {
			info := recover()
			if info == nil {
				return
			}

			signal, ok := info.(stopSignal)
			if !ok {
				panic(info)
			}

			stopped = signal.err
		}()

		stopped = action()
	}()

	return stopped
}

// Process evaluates items against the rule. It builds no debug error: a term whose attribute is missing or has
// the wrong type is false, and the evaluation makes no allocation for it. Use [Evaluator.ProcessDebug] to know why.
func (e *Evaluator) Process(items map[string]any) (bool, error) {
	var st evalState

	st.src.Attrs = items

	return e.run(&st)
}

// ProcessSource is Process over a Source: the attributes are read where they are, with no map built for the call.
func (e *Evaluator) ProcessSource(src *Source) (bool, error) {
	if src == nil {
		if e.terms != nil {
			return false, ErrSegmentsNotResolved
		}

		return false, e.nilSourceError(nil, false)
	}

	var st evalState

	st.src = *src

	match, err := e.run(&st)
	src.keepKeyBox(&st)

	return match, err
}

// ProcessDebug is Process that also returns the debug error of the call: why the last term that failed did (an
// attribute that is missing, an operand of the wrong type, an operation that the type does not have), or nil when no
// term failed. Such a term makes the rule false, and the call returns no error for it, except for an operation that
// the type does not have. The debug error is built when it is asked for, and it is the result of this call: it is not
// kept in the evaluator, so concurrent calls do not see each other's.
//
// The results are the match, the debug error and the error of the evaluation, in that order.
func (e *Evaluator) ProcessDebug(items map[string]any) (bool, *NestedError, error) {
	var state evalState

	state.src.Attrs = items

	match, err := e.run(&state)

	return match, state.debug.build(), err
}

// runUntilSegment is ProcessUntilSegmentSource over the state of the call.
//
//nolint:nonamedreturns // recover sets the result
func (e *Evaluator) runUntilSegment(state *evalState) (match, reached bool, retErr error) {
	defer func() {
		info := recover()
		if info != nil {
			match, reached = false, false
			retErr = recoveredPanicError{info: info}
		}
	}()

	if e.root == nil {
		return false, false, errInvalidRule2
	}

	state.stack.Reserve(e.spill)

	result := e.root.evalToSegment(state)

	// an error met before the first segment term ends the pass: the rule fails as it does without segments, and
	// nothing is looked up
	if state.err != nil {
		return false, false, state.err
	}

	if state.reached {
		return false, true, nil
	}

	return result, false, nil
}

// runSegments is ProcessSegmentsSource over the state of the call.
//
//nolint:nonamedreturns // recover sets the result
func (e *Evaluator) runSegments(state *evalState, states []SegmentState) (ret Match, retErr error) {
	defer func() {
		info := recover()
		if info != nil {
			retErr = recoveredPanicError{info: info}
			ret = MatchUnknown
		}
	}()

	err := e.checkSegmentStates(states)
	if err != nil {
		return MatchUnknown, err
	}

	if e.root == nil {
		return MatchUnknown, errInvalidRule2
	}

	state.stack.Reserve(e.spill)

	result := e.root.evalMatch(state, states)

	if state.err != nil {
		return MatchUnknown, state.err
	}

	return result, nil
}

// run evaluates the rule with the state st. A call that panics has no debug error.
//
//nolint:nonamedreturns // recover sets the result
func (e *Evaluator) run(state *evalState) (ret bool, retErr error) {
	// antlr lib has panics for exceptions so we have to put a recover here
	// in the unlikely case there is an exception
	defer func() {
		info := recover()
		if info != nil {
			retErr = recoveredPanicError{info: info}
			ret = false
			state.debug = debugFacts{}
		}
	}()

	if e.terms != nil {
		return false, ErrSegmentsNotResolved
	}

	if e.root == nil {
		return false, errInvalidRule2
	}

	state.stack.Reserve(e.spill)

	result := e.root.eval(state)
	if state.err != nil {
		return false, state.err
	}

	return result, nil
}

func getString(s string) string {
	if len(s) > quoteChars {
		return s[1 : len(s)-1]
	}

	return ""
}

// Evaluate reports whether the rule matches the items, and false if the rule does not compile.
func Evaluate(rule string, items map[string]any) bool {
	ev, err := NewEvaluator(rule)
	if err != nil {
		return false
	}

	result, err := ev.Process(items)
	if err != nil {
		return false
	}

	return result
}

// checkSegmentStates is the check of the number of states of a second pass.
func (e *Evaluator) checkSegmentStates(states []SegmentState) error {
	if len(states) != len(e.terms) {
		return fmt.Errorf("%w: got %d, want %d", ErrSegmentStates, len(states), len(e.terms))
	}

	return nil
}

// nilSourceError is the error of a call with a nil Source: the checks that the call makes before it reads the Source
// come first (the states of a second pass, then the root), so the error is the one that a call with a Source gets.
func (e *Evaluator) nilSourceError(states []SegmentState, second bool) error {
	if second {
		err := e.checkSegmentStates(states)
		if err != nil {
			return err
		}
	}

	if e.root == nil {
		return errInvalidRule2
	}

	return errNilSource
}

func (e recoveredPanicError) Error() string { return fmt.Sprintf("%q", e.info) }

// The assert functions return v as the type they name. A mismatch is a bug of the evaluator, not a bad rule: they
// panic, and the recover of the evaluation reports it as an error, as the unchecked type assertion they replace did.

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
