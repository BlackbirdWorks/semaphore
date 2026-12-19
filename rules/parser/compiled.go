package parser

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/antlr4-go/antlr/v4"
	"github.com/blang/semver/v4"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/attrstack"
	"github.com/blackbirdworks/semaphore/rules/parser/internal/hashset"
	"github.com/blackbirdworks/semaphore/rules/parser/internal/plainversion"
)

const (
	trueLiteral = "true"
)

type nodeKind int

// The list length from which IN uses a hash set instead of a linear scan. Below it the scan is as fast and the set
// only costs memory. A scan of strings costs about 2.7 ns for each element whose length is the one looked for, and a
// lookup in the set about 40 ns: the set is faster from 16 elements, and holds less than the list from 16 elements
// (measured: 745 bytes against 880 for 16 strings, 1,641 against 2,400 for 63, and 8% fewer allocations to build).
// A scan of ints costs 0.3 ns for each element: the set pays from 64.
const (
	inSetMinStrings = 16
	inSetMinInts    = 64
)

const (
	nodeParen nodeKind = iota
	nodeLogical
	nodePresent
	nodeCompare
	// nodeSegment is a segment() term, see segment.go: it is only evaluated by evalMatch.
	nodeSegment
)

type valueKind int

const (
	valueConst valueKind = iota
	valueInts
	valueDoubles
	valueStrings
)

// node is one immutable node of a rule compiled from the ANTLR parse tree.
// Everything that does not depend on the input object (operators, constants,
// attribute paths, IN lists) is resolved once by compileQuery so that eval
// never touches the parse tree. Paren and logical nodes only use the fields
// below; present and compare nodes are allocated as a compareNode holding
// the rest, so the common inner nodes stay small.
type node struct {
	left, right *node
	cmp         *compareNode // present / compare: the compareNode this node is part of
	kind        nodeKind
	// paren / logical
	not  bool // paren: negate the result
	isOr bool // logical: or (true) / and (false)
}

// compareNode is a present or compare node.
type compareNode struct {
	node

	// folded is the string literal of the rule, lower-cased once when the rule was compiled: the operations compare
	// the lower-cased operands. rightOp keeps the literal as it is written, which the debug error shows.
	folded   Operand
	listOp   Operand         // lists: the parsed list ([]int, []float64 or []string)
	rightOp  Operand         // valueConst: operand set for the rule value
	valErr   error           // valueConst: error set on eval (invalid integer)
	listErr  error           // lists: parse error of the first bad element; the list then holds the elements before it
	strSet   *hashset.StrSet // long string lists: the packed list and its hash index, used by IN; listOp is nil then
	intSet   *hashset.IntSet // long int lists: hash index over listOp, used by IN
	version  *versionCompare // set instead of using apply for a pre-parsed rule version
	apply    func(Operand, Operand) (bool, error)
	attrPath string
	// path is the attribute path of a present or compare node
	path   []string
	opType int
	// term is the index of the segment term of a nodeSegment node, in Evaluator.terms.
	term    int
	valKind valueKind
	// opKind says which operation apply belongs to, to make the same operation again, see debugFacts.build.
	opKind operationKind

	// keyOp is the comparison of the targeting key with a string literal by an operator that has an
	// ASCII answer (the literal is folded): the key is then compared as a string, with no box, see evalKey.
	// keyOpSet says it is in use; the value is held in the node so that compiling a rule allocates nothing for it.
	keyOp    StringOperation
	keyOpSet bool
}

func newCompareNode(kind nodeKind, path []string) *compareNode {
	c := &compareNode{path: path}
	c.kind = kind
	c.cmp = c

	return c
}

// evalState mirrors the mutable state the visitor keeps while walking a
// rule, including its quirks (stale leftOp/rightOp, the attribute stack).
type evalState struct {
	leftOp  Operand
	rightOp Operand
	err     error
	debug   debugFacts
	src     Source
	stack   attrstack.Stack
	// reached is set by the first pass of a rule with segment terms when it reaches a segment term, see evalToSegment.
	reached bool
}

// pendingKey is put into leftOp by a key comparison that did not box the key (see evalKey): it says that the left
// operand is the targeting key of src, which is boxed when something reads leftOp (see materialize). The marker is
// checked only where a term leaves leftOp as it was, so the paths that assign leftOp have no extra work.
type pendingKey struct{}

// materialize puts the key into leftOp, when an evaluation left it unboxed: the quirk of a stale left operand that a
// later term reads is kept as it was.
//
// It stays out of line on purpose: inlined into resolve, the Process rows of the parser benchmarks were slower
// (geomean +5.2%, ProcessParallel +20%, ComplexProcess/miss +13%, 6 alternating rounds, PGO off).
//
//go:noinline
func (st *evalState) materialize() {
	st.leftOp = st.src.Attribute("key")
}

func (st *evalState) resolve(path []string) {
	last := len(path) - 1
	for _, name := range path[:last] {
		if st.stack.Len() == 0 {
			st.stack.Push(st.src.Attribute(name))

			continue
		}

		item := st.stack.Top()
		if item == nil {
			if _, pending := st.leftOp.(pendingKey); pending {
				st.materialize()
			}

			return
		}

		st.stack.Push(assertMap(item)[name])
	}

	if st.stack.Len() == 0 {
		st.leftOp = st.src.Attribute(path[last])

		return
	}

	item := st.stack.Top()
	st.stack.Pop()

	if item == nil {
		if _, pending := st.leftOp.(pendingKey); pending {
			st.materialize()
		}

		return
	}

	st.leftOp = assertMap(item)[path[last]]
	st.stack.Clear()
}

func (n *node) eval(state *evalState) bool {
	switch n.kind {
	case nodeParen:
		result := n.left.eval(state)
		if n.not {
			return !result
		}

		return result
	case nodeLogical:
		left := n.left.eval(state)
		if n.isOr {
			if left {
				return left
			}

			return n.right.eval(state)
		}

		if !left {
			return left
		}

		return n.right.eval(state)
	case nodePresent:
		state.resolve(n.cmp.path)

		return state.leftOp != nil
	case nodeCompare:
		return n.cmp.evalCompare(state)
	case nodeSegment:
		// unreachable: the rules with segment terms are evaluated by evalMatch, Process refuses them
		return false
	default:
		panic(fmt.Sprintf("unexpected node kind %d", n.kind))
	}
}

// evalToSegment is eval for the first pass of a rule with segment terms: two valued, left to right, with the short
// circuit of eval, exactly as a rule without segment terms is evaluated, and it stops at the first segment term it
// reaches (state.reached is set, the result is then meaningless).
func (n *node) evalToSegment(state *evalState) bool {
	switch n.kind {
	case nodeParen:
		result := n.left.evalToSegment(state)
		if state.reached {
			return false
		}

		if n.not {
			return !result
		}

		return result
	case nodeLogical:
		left := n.left.evalToSegment(state)
		if state.reached {
			return false
		}

		if n.isOr == left { // true or ..., false and ...: the left side decides
			return left
		}

		return n.right.evalToSegment(state)
	case nodeSegment:
		state.reached = true

		return false
	case nodePresent, nodeCompare:
		return n.eval(state)
	}

	return false
}

// evalMatch is eval for the second pass of a rule with segment terms: three-valued, left to right. The right side of
// "and" and "or" is evaluated when the left side does not decide the result, an unknown left side included
// ("unknown or x" evaluates x, "unknown and x" evaluates x, as Kleene's logic needs it), and is not evaluated when
// it does ("true or x", "false and x"), as eval does.
func (n *node) evalMatch(state *evalState, states []SegmentState) Match {
	switch n.kind {
	case nodeParen:
		result := n.left.evalMatch(state, states)
		if n.not {
			return result.Not()
		}

		return result
	case nodeLogical:
		decisive, neutral := MatchNo, MatchYes // and
		if n.isOr {
			decisive, neutral = MatchYes, MatchNo
		}

		left := n.left.evalMatch(state, states)
		if left == decisive {
			return decisive
		}

		right := n.right.evalMatch(state, states)
		if right == decisive {
			return decisive
		}

		if left == neutral && right == neutral {
			return neutral
		}

		return MatchUnknown
	case nodeSegment:
		return states[n.cmp.term].Match()
	case nodePresent, nodeCompare:
		return matchOf(n.eval(state))
	}

	return MatchUnknown
}

func (n *compareNode) setRight(state *evalState) {
	if n.valKind != valueConst && n.listErr == nil && state.rightOp == nil {
		state.rightOp = n.listValue()

		return
	}

	switch n.valKind {
	case valueInts:
		state.rightOp = appendList(state.rightOp, assertInts(n.listOp))

		if n.listErr != nil {
			state.err = cloneErr(n.listErr)
		}
	case valueDoubles:
		state.rightOp = appendList(state.rightOp, assertFloats(n.listOp))

		if n.listErr != nil {
			state.err = cloneErr(n.listErr)
		}
	case valueStrings:
		state.rightOp = appendList(state.rightOp, assertStrings(n.listValue()))
	case valueConst:
		state.rightOp = n.rightOp
		if n.valErr != nil {
			state.err = cloneErr(n.valErr)
		}
	}
}

// appendList returns the list held by current (an empty one when there is none) followed by add.
func appendList[T any](current any, add []T) []T {
	var list []T
	if current == nil {
		list = []T{}
	} else {
		list = assertSlice[T](current)
	}

	return append(list, add...)
}

// evalKey answers a comparison of the targeting key with a string literal without boxing the key, when nothing is
// pending in the evaluation state and the answer is known from the ASCII bytes. ok is false otherwise: the comparison
// is then evaluated with the key as a value.
func (n *compareNode) evalKey(state *evalState) (bool, bool) {
	if !state.src.Reserved || state.stack.Len() != 0 || state.rightOp != nil || state.err != nil {
		return false, false
	}

	literal, _ := n.folded.(string)

	result, ok := n.keyOp.compareStrings(n.opType, state.src.Key, literal)
	if ok {
		state.leftOp = pendingKey{}
	}

	return result, ok
}

func (n *compareNode) evalCompare(state *evalState) bool {
	if n.keyOpSet {
		if result, ok := n.evalKey(state); ok {
			return result
		}
	}

	state.resolve(n.path)

	if n.strSet != nil || n.intSet != nil {
		if r, ok := n.setIN(state); ok {
			return r
		}
	}

	n.setRight(state)

	if state.err != nil {
		return false
	}

	var (
		ret bool
		err error
	)
	if n.version != nil {
		ret, err = n.version.compare(state.leftOp)
	} else {
		right := state.rightOp
		if n.folded != nil {
			right = n.folded
		}

		ret, err = n.apply(state.leftOp, right)
	}

	if err != nil {
		n.setDebugErr(state, err)

		ret = false
	}

	state.rightOp = nil

	return ret
}

// listValue returns the parsed list as an operand. A packed long string
// list is expanded into a fresh []string; that only happens off the hash
// lookup path (errors, stale operands, operators other than IN).
func (n *compareNode) listValue() any {
	if n.strSet != nil {
		return n.strSet.Slice()
	}

	return n.listOp
}

// setIN answers IN for long compiled string/int lists with a hash lookup,
// before the list operand is materialized. It preserves the linear scan's
// semantics (exact, case-sensitive string equality; int left operand only).
// It applies only when nothing is pending in the evaluation state (no stale
// operand, no earlier error) and the left operand passes the same type check;
// otherwise it reports false and the regular linear path runs, producing the
// original errors and debug errors.
func (n *compareNode) setIN(state *evalState) (bool, bool) {
	if n.opType != JsonQueryParserIN || n.listErr != nil || n.version != nil || state.rightOp != nil ||
		state.err != nil {
		return false, false
	}

	switch {
	case n.strSet != nil:
		switch left := state.leftOp.(type) {
		case string:
			return n.strSet.Has(left), true
		case fmt.Stringer:
			return n.strSet.Has(left.String()), true
		}

		// a missing attribute or an operand of another type: the answer is false, and the list is not expanded for a
		// debug error that nobody reads (ProcessDebug builds it from the facts)
		n.setDebugErr(state, errOperand)

		return false, true
	case n.intSet != nil:
		left, ok := state.leftOp.(int)
		if !ok {
			return false, false
		}

		return n.intSet.Has(left), true
	}

	return false, false
}

// setDebugErr records the failure of a term: the term, what the operation returned and the operands. It builds no
// error: nobody reads it in an evaluation, and one that is asked for is built from these facts, see
// [Evaluator.ProcessDebug]. The facts of a later failure replace these.
func (n *compareNode) setDebugErr(state *evalState, err error) {
	// Operations return the sentinels unwrapped; the exact comparison is kept because the wrapping-aware
	// forms measurably slow the evaluation path.
	switch err {
	case ErrInvalidOperation: //nolint:errorlint // evaluation hot path: operations return ErrInvalidOperation unwrapped
		// in case of invalid operation lets rather
		// be conservative and return false because the rule doesn't even make
		// sense. It can be argued that it would be false positive if we were
		// to return true
		state.err = err
	default:
	}

	state.debug = debugFacts{term: n, err: err, left: state.leftOp, right: state.rightOp}
}

// debugFacts is what an evaluation keeps of the last term that failed, to build its debug error when it is asked for.
type debugFacts struct {
	term        *compareNode
	err         error
	left, right Operand
}

// build is the debug error of the facts, or nil when no term failed.
func (f *debugFacts) build() *NestedError {
	term := f.term
	if term == nil {
		return nil
	}

	err := f.err

	if f.right == nil && term.strSet != nil {
		// a packed string list that the evaluation did not expand
		f.right = term.listValue()
	}

	if errors.Is(err, errOperand) {
		// the compiled operation did not build its error: the operation of the zero value does, from the same operands
		_, err = term.strictApply()(f.left, f.right)
		if err == nil {
			return nil
		}
	}

	switch err {
	case ErrInvalidOperation: //nolint:errorlint // the operations return the sentinels unwrapped
		return newNestedError(err, "Not a valid operation for datatypes").Set(ErrVals{
			errValOperation:     term.opType,
			errValObjectOperand: f.left,
			errValRuleOperand:   copyOperand(f.right),
		})
	case ErrEvalOperandMissing:
		return newNestedError(err, "Eval operand missing in input object").Set(ErrVals{
			errValAttrPath: term.attrPath,
		})
	}

	msg := "unknown error"

	if eio, ok := err.(*InvalidOperandError); ok { //nolint:errorlint // operations return *InvalidOperandError unwrapped
		msg = "operands are not the right value type"

		if term.valKind != valueConst {
			// the operand may be the shared compiled list
			c := *eio
			c.Val = copyOperand(c.Val)
			c.typeObj = copyOperand(c.typeObj)
			err = &c
		}
	}

	return newNestedError(err, msg).Set(ErrVals{
		errValAttrPath:      term.attrPath,
		errValObjectOperand: f.left,
		errValRuleOperand:   copyOperand(f.right),
	})
}

// strictApply is the operation of the term made as a caller of the package makes it, whose errors are complete.
func (n *compareNode) strictApply() func(Operand, Operand) (bool, error) {
	return applyForKind(n.opKind, false, n.opType, false)
}

// copyOperand copies compiled IN lists before they are exposed through a
// debug error so callers cannot mutate the shared rule constants.
func copyOperand(operand Operand) any {
	switch val := operand.(type) {
	case []int:
		return append(make([]int, 0, len(val)), val...)
	case []float64:
		return append(make([]float64, 0, len(val)), val...)
	case []string:
		return append(make([]string, 0, len(val)), val...)
	}

	return operand
}

// cloneErr returns a fresh copy of a pre-computed parse error so each call
// surfaces its own error value.
func cloneErr(err error) error {
	if ne, ok := err.(*strconv.NumError); ok { //nolint:errorlint // returned unwrapped by strconv
		c := *ne

		return &c
	}

	return err
}

// compileQuery compiles the parse tree of a rule without segment terms. A tree that the compiler does not handle is
// refused with [ErrNotCompiled].
func compileQuery(
	tree antlr.ParseTree,
) (root *node, maxPath int, err error) { //nolint:nonamedreturns // recover sets the error
	defer func() {
		if info := recover(); info != nil {
			root, maxPath, err = nil, 0, fmt.Errorf("%w: %v", ErrNotCompiled, info)
		}
	}()

	src := &sourceText{}
	root = compileTree(tree, src)

	return root, src.maxPath, nil
}

// compileSegmentQuery is compileQuery for a rule that has segment() terms: it sets the root and the terms of e, and
// returns the most segments of a path.
func (e *Evaluator) compileSegmentQuery(
	tree antlr.ParseTree,
) (maxPath int, err error) { //nolint:nonamedreturns // recover sets the error
	seg := &segmentCompiler{}

	defer func() {
		if info := recover(); info != nil {
			e.root, e.terms, maxPath, err = nil, nil, 0, fmt.Errorf("%w: %v", ErrNotCompiled, info)
		}
	}()

	src := &sourceText{seg: seg}
	root := compileTree(tree, src)

	if seg.err != nil {
		return 0, seg.err
	}

	e.root, e.terms = root, seg.terms

	return src.maxPath, nil
}

// compileSegmentTerm returns the node of a "<attribute> in <marker literal>" comparison, see scanSegments.
func compileSegmentTerm(seg *segmentCompiler, ctx *CompareExpContext, src *sourceText) (*node, bool) {
	if ctx.op.GetTokenType() != JsonQueryParserIN {
		return nil, false
	}

	literal, ok := ctx.Value().(*StringContext)
	if !ok {
		return nil, false
	}

	name, ok := segmentName(getString(literal.GetText()))
	if !ok {
		return nil, false
	}

	path := compileAttrPath(ctx.AttrPath(), src)

	term, err := seg.termFor(name, path)
	if err != nil {
		seg.err = err
	}

	cmpNode := newCompareNode(nodeSegment, path)
	cmpNode.term = term

	return &cmpNode.node, true
}

func compileTree(tree antlr.ParseTree, src *sourceText) *node {
	switch val := tree.(type) {
	case *ParenExpContext:
		return &node{kind: nodeParen, left: compileTree(val.Query(), src), not: val.NOT() != nil}
	case *LogicalExpContext:
		return &node{
			kind:  nodeLogical,
			left:  compileTree(val.Query(0), src),
			right: compileTree(val.Query(1), src),
			isOr:  val.LOGICAL_OPERATOR().GetText() == "or",
		}
	case *PresentExpContext:
		return &newCompareNode(nodePresent, compileAttrPath(val.AttrPath(), src)).node
	case *CompareExpContext:
		if src.seg != nil {
			if segNode, ok := compileSegmentTerm(src.seg, val, src); ok {
				return segNode
			}
		}

		cmpNode := newCompareNode(nodeCompare, compileAttrPath(val.AttrPath(), src))
		cmpNode.attrPath = val.AttrPath().GetText()
		cmpNode.opType = val.op.GetTokenType()
		isVersion := compileValue(cmpNode, val.Value(), src)

		if cmpNode.apply == nil {
			panic(fmt.Sprintf("no operation for operator token %d", cmpNode.opType))
		}

		if isVersion {
			ruleVersion := assertString(cmpNode.rightOp)
			cmpNode.version = compileVersionCompare(ruleVersion, cmpNode.opType)
		}

		cmpNode.compileKeyOp(isVersion)

		return &cmpNode.node
	default:
		// unreachable with the grammar; compile recovers and falls back to
		// the visitor
		panic(fmt.Sprintf("unexpected parse tree node %T", tree))
	}
}

func compileAttrPath(ctx IAttrPathContext, src *sourceText) []string {
	names := ctx.AllATTRNAME()
	path := make([]string, len(names))

	for i, name := range names {
		path[i] = name.GetText()
	}

	src.maxPath = max(src.maxPath, len(path))

	return path
}

func applyFor(operation Operation, opType int) func(Operand, Operand) (bool, error) {
	switch opType {
	case JsonQueryParserEQ:
		return operation.EQ
	case JsonQueryParserNE:
		return operation.NE
	case JsonQueryParserGT:
		return operation.GT
	case JsonQueryParserLT:
		return operation.LT
	case JsonQueryParserLE:
		return operation.LE
	case JsonQueryParserGE:
		return operation.GE
	case JsonQueryParserCO:
		return operation.CO
	case JsonQueryParserSW:
		return operation.SW
	case JsonQueryParserEW:
		return operation.EW
	case JsonQueryParserIN:
		return operation.IN
	}

	return nil
}

// versionCompare is a VersionOperation comparison whose rule version was
// parsed at compile time.
type versionCompare struct {
	// want reports whether left.Compare(right) satisfies the operator.
	want  func(cmp int) bool
	right semver.Version
}

// compileVersionCompare returns a comparison against the pre-parsed version
// right for the six comparison operators, or nil to keep VersionOperation
// (other operators, or a rule version semver rejects: its error is then
// produced on every Process exactly as before).
func compileVersionCompare(right string, opType int) *versionCompare {
	var want func(int) bool

	switch opType {
	case JsonQueryParserEQ:
		want = func(c int) bool { return c == 0 }
	case JsonQueryParserNE:
		want = func(c int) bool { return c != 0 }
	case JsonQueryParserGT:
		want = func(c int) bool { return c > 0 }
	case JsonQueryParserLT:
		want = func(c int) bool { return c < 0 }
	case JsonQueryParserGE:
		want = func(c int) bool { return c >= 0 }
	case JsonQueryParserLE:
		want = func(c int) bool { return c <= 0 }
	default:
		return nil
	}

	ver, err := semver.Make(right)
	if err != nil {
		return nil
	}

	return &versionCompare{right: ver, want: want}
}

// compare mirrors VersionOperation.get followed by the comparison; the rule
// operand is always the compiled version string, so only left is checked. It returns errOperand for a left
// operand that is not a version, see [NullOperation].
func (c *versionCompare) compare(left Operand) (bool, error) {
	leftVal, ok := left.(string)
	if !ok {
		return false, errOperand
	}

	leftVer, res := plainversion.Parse(leftVal, nil)

	switch res {
	case plainversion.Valid:
	case plainversion.Invalid:
		return false, errOperand
	case plainversion.Unsupported:
		return c.comparePrerelease(leftVal)
	}

	return c.want(leftVer.Compare(c.right)), nil
}

// comparePrerelease is compare for a left operand that has a prerelease. It parses the version in a buffer on the
// stack, so the buffer is here and not in compare, which would clear it on every call. A prerelease of more than
// plainversion.MaxPrerelease identifiers is left to semver.Make.
func (c *versionCompare) comparePrerelease(version string) (bool, error) {
	var pre [plainversion.MaxPrerelease]semver.PRVersion

	ver, res := plainversion.Parse(version, &pre)

	switch res {
	case plainversion.Valid:
	case plainversion.Invalid:
		return false, errOperand
	case plainversion.Unsupported:
		var err error

		ver, err = semver.Make(version)
		if err != nil {
			return false, errOperand
		}
	}

	return c.want(ver.Compare(c.right)), nil
}

// compileValue pre-parses the right-hand side of a comparison into target, wires
// target.apply for target.opType, and reports whether the comparison is a version
// comparison.
func compileValue(target *compareNode, v IValueContext, src *sourceText) bool {
	isVersion := false

	switch ctx := v.(type) {
	case *BooleanContext:
		// the BOOLEAN token only matches true or false, so this cannot fail
		target.rightOp = ctx.GetText() == trueLiteral
		target.opKind = kindBool
	case *NullContext:
		target.opKind = kindNull
	case *StringContext:
		text := getString(ctx.GetText())
		target.rightOp = text
		target.folded = strings.ToLower(text)
		target.opKind = kindString
	case *DoubleContext:
		// an unparsable double leaves the operand nil without an error
		val, err := strconv.ParseFloat(ctx.GetText(), 64)
		if err == nil {
			target.rightOp = val
		}

		target.opKind = kindFloat
	case *VersionContext:
		target.rightOp = ctx.VERSION().GetText()
		target.opKind = kindVersion
		isVersion = true
	case *LongContext:
		val, err := strconv.Atoi(ctx.GetText())
		if err != nil {
			target.valErr = err
		} else {
			target.rightOp = val
		}

		target.opKind = kindInt
	case *ListOfIntsContext:
		target.compileInts(ctx)

		target.opKind = kindInt
	case *ListOfDoublesContext:
		target.compileDoubles(ctx)

		target.opKind = kindFloat
	case *ListOfStringsContext:
		target.compileStrings(ctx, src)

		target.opKind = kindString
	default:
		target.opKind = kindNull
	}

	literal, _ := target.folded.(string)
	target.apply = applyForKind(target.opKind, true, target.opType, isASCII(literal))

	return isVersion
}

// operationKind is the kind of operation that compares a value: the type of the value on the right of the comparison.
type operationKind uint8

const (
	kindNull operationKind = iota
	kindBool
	kindString
	kindFloat
	kindVersion
	kindInt
)

// applyForKind is applyFor for the operation of a kind. The compiler asks for compiled operations, see
// [NullOperation].
func applyForKind(kind operationKind, compiled bool, opType int, rhsASCII bool) func(Operand, Operand) (bool, error) {
	base := NullOperation{compiled: compiled}

	switch kind {
	case kindBool:
		return applyFor(&BoolOperation{NullOperation: base}, opType)
	case kindString:
		return applyFor(&StringOperation{NullOperation: base, rhsASCII: rhsASCII}, opType)
	case kindFloat:
		return applyFor(&FloatOperation{NullOperation: base}, opType)
	case kindVersion:
		return applyFor(&VersionOperation{NullOperation: base}, opType)
	case kindInt:
		return applyFor(&IntOperation{NullOperation: base}, opType)
	case kindNull:
	}

	return applyFor(&base, opType)
}

// compileInts pre-parses an int list into n, with a hash index when it is long.
// A bad element stops the list and is kept as the list error.
func (n *compareNode) compileInts(ctx *ListOfIntsContext) {
	n.valKind = valueInts
	ints := []int{}

	for sub := ctx.ListInts().SubListOfInts(); ; {
		val, err := strconv.Atoi(sub.INT().GetText())
		if err != nil {
			n.listErr = err

			break
		}

		ints = append(ints, val)

		next := sub.SubListOfInts()
		if next == nil || next.IsEmpty() {
			break
		}

		sub = next
	}

	capped := slices.Clip(ints)

	n.listOp = capped
	if len(ints) >= inSetMinInts {
		n.intSet = hashset.NewIntSet(capped)
	}
}

// compileDoubles pre-parses a float list into n. A bad element stops the list and
// is kept as the list error.
func (n *compareNode) compileDoubles(ctx *ListOfDoublesContext) {
	n.valKind = valueDoubles
	doubles := []float64{}

	for sub := ctx.ListDoubles().SubListOfDoubles(); ; {
		val, err := strconv.ParseFloat(sub.DOUBLE().GetText(), 64)
		if err != nil {
			n.listErr = err

			break
		}

		doubles = append(doubles, val)

		next := sub.SubListOfDoubles()
		if next == nil || next.IsEmpty() {
			break
		}

		sub = next
	}

	n.listOp = slices.Clip(doubles)
}

// compileStrings pre-parses a string list into n, packed with a hash index when it
// is long enough.
func (n *compareNode) compileStrings(ctx *ListOfStringsContext, src *sourceText) {
	n.valKind = valueStrings

	var tokens []antlr.Token
	for sub := ctx.ListStrings().SubListOfStrings(); ; {
		tokens = append(tokens, sub.STRING().GetSymbol())

		next := sub.SubListOfStrings()
		if next == nil || next.IsEmpty() {
			break
		}

		sub = next
	}

	if len(tokens) >= inSetMinStrings {
		if set := packStrings(tokens, src); set != nil {
			n.strSet = set

			return
		}
	}

	strs := make([]string, len(tokens))
	for i, t := range tokens {
		strs[i] = getString(t.GetText())
	}

	n.listOp = slices.Clip(strs)
}

// compileKeyOp sets keyOp for a comparison of the targeting key, see evalKey.
func (n *compareNode) compileKeyOp(isVersion bool) {
	if n.opKind != kindString || n.valKind != valueConst || n.folded == nil || isVersion || len(n.path) != 1 {
		return
	}

	if n.path[0] != "key" && n.path[0] != "targetingKey" {
		return
	}

	literal, _ := n.folded.(string)

	switch n.opType {
	case JsonQueryParserEQ, JsonQueryParserNE, JsonQueryParserSW, JsonQueryParserEW, JsonQueryParserGT,
		JsonQueryParserLT, JsonQueryParserGE, JsonQueryParserLE:
		n.keyOp = StringOperation{rhsASCII: isASCII(literal)}
		n.keyOp.compiled = true
		n.keyOpSet = true
	}
}
