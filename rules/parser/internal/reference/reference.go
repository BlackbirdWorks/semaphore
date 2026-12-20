// Package reference is the reference evaluator of the query grammar: it walks the parse tree with the ANTLR
// visitor, the way the evaluator worked before rules were compiled. It exists to check the compiled evaluator of
// package parser against: the differential tests and fuzz targets compare the result, the error and the debug
// error of both. Production does not evaluate with it.
//
// The package keeps its own copies of the small helpers it needs (the type assertions, the string literal
// reader, the keys of the debug error), so that the oracle does not share code with the evaluator it checks.
package reference

import (
	"errors"
	"fmt"
	"reflect"
	"strconv"

	"github.com/antlr4-go/antlr/v4"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

// ruleError is an error with a fixed text. The texts are the ones of the evaluator, which callers observe, so they
// keep their capital letter.
type ruleError string

func (e ruleError) Error() string { return string(e) }

const (
	errInvalidRule      ruleError = "Invalid rule"
	errUnknownOperation ruleError = "Unknown operation"
)

// Keys of the values attached to the debug error.
const (
	errValOperation     = "operation"
	errValObjectOperand = "object_path_operand"
	errValRuleOperand   = "rule_operand"
	errValAttrPath      = "attr_path"
)

// Result is what Evaluate returns.
type Result struct {
	// Err is the error of the rule.
	Err error
	// DebugErr is the error that the rule recorded for debugging, with the values that it was evaluated on.
	DebugErr error
	// Match is the result of the rule: false when Err is set.
	Match bool
}

// Evaluate evaluates a parse tree of the grammar against items by walking it with the visitor. It does not
// recover from the panics of the antlr runtime or of a failed type assertion: the caller does.
func Evaluate(tree antlr.ParseTree, items map[string]any) Result {
	walker := newVisitor(items)
	result := walker.Visit(tree)

	if result == nil || walker.err != nil {
		return Result{Err: walker.err, DebugErr: walker.debugErr}
	}

	return Result{Match: assertBool(result), Err: walker.err, DebugErr: walker.debugErr}
}

func newNestedError(err error, msg string) *parser.NestedError {
	return &parser.NestedError{Err: err, Msg: msg}
}

// The assert functions return v as the type they name and panic on a mismatch, with the text of the failed
// unchecked type assertion.

func assertBool(v any) bool {
	res, ok := v.(bool)
	if !ok {
		panicConversion(v, "bool")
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

// quoteChars is the number of characters of the quotes around a string literal.
const quoteChars = 2

func getString(s string) string {
	if len(s) > quoteChars {
		return s[1 : len(s)-1]
	}

	return ""
}

type objStack struct {
	items []any
}

func (o *objStack) empty() bool {
	return len(o.items) == 0
}

func (o *objStack) peek() any {
	return o.items[len(o.items)-1]
}

func (o *objStack) pop() any {
	val := o.peek()
	o.items = o.items[:len(o.items)-1]

	return val
}

func (o *objStack) push(item any) {
	o.items = append(o.items, item)
}

func (o *objStack) clear() {
	o.items = nil
}

// visitor walks a parsed JSON query tree and evaluates it against an item.
type visitor struct {
	antlr.ParseTreeVisitor

	item map[string]any

	stack *objStack

	currentOperation parser.Operation
	leftOp           parser.Operand
	rightOp          parser.Operand

	err      error
	debugErr error
}

// newVisitor returns a visitor that evaluates queries against item.
func newVisitor(item map[string]any) *visitor {
	return &visitor{
		stack: &objStack{},
		item:  item,
	}
}

// Visit dispatches a parse tree node to the matching visit method and returns false once an error is recorded.
func (j *visitor) Visit(tree antlr.ParseTree) any {
	if j.hasErr() {
		return false
	}

	switch val := tree.(type) {
	case *parser.LogicalExpContext:
		return assertBool(val.Accept(j))
	case *parser.CompareExpContext:
		return assertBool(val.Accept(j))
	case *parser.ParenExpContext:
		return assertBool(val.Accept(j))
	case *parser.PresentExpContext:
		return assertBool(val.Accept(j))
	default:
		j.setErr(errInvalidRule)

		return false
	}
}

// VisitParenExp evaluates a parenthesized query and negates it when NOT is present.
func (j *visitor) VisitParenExp(ctx *parser.ParenExpContext) any {
	result := assertBool(ctx.Query().Accept(j))
	if ctx.NOT() != nil {
		return !result
	}

	return result
}

// VisitLogicalExp evaluates an and/or expression of two queries.
func (j *visitor) VisitLogicalExp(ctx *parser.LogicalExpContext) any {
	left := assertBool(ctx.Query(0).Accept(j))

	op := ctx.LOGICAL_OPERATOR().GetText()
	if op == "or" {
		if left {
			return left
		}

		return assertBool(ctx.Query(1).Accept(j))
	}
	// means it is and
	if !left {
		return left
	}

	return assertBool(ctx.Query(1).Accept(j))
}

// VisitPresentExp reports whether the attribute path resolves to a value.
func (j *visitor) VisitPresentExp(ctx *parser.PresentExpContext) any {
	ctx.AttrPath().Accept(j)

	return j.leftOp != nil
}

// VisitCompareExp evaluates a comparison between an attribute path and a value.
func (j *visitor) VisitCompareExp(ctx *parser.CompareExpContext) any {
	ctx.AttrPath().Accept(j)
	ctx.Value().Accept(j)

	if j.hasErr() {
		return false
	}

	apply := operationFor(j.currentOperation, ctx.GetOp().GetTokenType())
	if apply == nil {
		err := fmt.Errorf(
			"%w %s",
			errUnknownOperation,
			ctx.GetOp().GetText(),
		)
		j.setErr(err)

		return false
	}
	defer func() { j.rightOp = nil }()

	ret, err := apply(j.leftOp, j.rightOp)
	if err != nil {
		j.recordCompareError(ctx, err)

		return false
	}

	return ret
}

// operationFor returns the method of operation that implements the comparison of the token, nil if there is none.
func operationFor(operation parser.Operation, tokenType int) func(parser.Operand, parser.Operand) (bool, error) {
	switch tokenType {
	case parser.JsonQueryParserEQ:
		return operation.EQ
	case parser.JsonQueryParserNE:
		return operation.NE
	case parser.JsonQueryParserGT:
		return operation.GT
	case parser.JsonQueryParserLT:
		return operation.LT
	case parser.JsonQueryParserLE:
		return operation.LE
	case parser.JsonQueryParserGE:
		return operation.GE
	case parser.JsonQueryParserCO:
		return operation.CO
	case parser.JsonQueryParserSW:
		return operation.SW
	case parser.JsonQueryParserEW:
		return operation.EW
	case parser.JsonQueryParserIN:
		return operation.IN
	default:
		return nil
	}
}

// VisitAttrPath resolves an attribute path against the item and records the left operand.
//
// This is the one place where the oracle deliberately differs from nikunjy/rules and GO Feature Flag (#805): when a
// parent of the path is absent, upstream returns with the left operand and the attribute stack of the term before,
// so "plan eq \"pro\" and org.tier eq \"pro\"" matches a context without org. Here the path then resolves as an
// absent attribute, as a missing top-level attribute does: the left operand is nil and the stack is empty.
func (j *visitor) VisitAttrPath(ctx *parser.AttrPathContext) any {
	names := ctx.AllATTRNAME()
	last := len(names) - 1

	for i, name := range names {
		var item any

		if i < last {
			if !j.stack.empty() {
				item = j.stack.peek()
			} else {
				item = j.item
			}

			if item == nil {
				j.stack.clear()
				j.leftOp = nil

				return nil
			}

			j.stack.push(assertMap(item)[name.GetText()])

			continue
		}

		if !j.stack.empty() {
			item = j.stack.pop()
		} else {
			item = j.item
		}

		if item == nil {
			j.stack.clear()
			j.leftOp = nil

			return nil
		}

		j.leftOp = assertMap(item)[name.GetText()]
		j.stack.clear()
	}

	return nil
}

// VisitBoolean records a boolean literal as the right operand.
func (j *visitor) VisitBoolean(ctx *parser.BooleanContext) any {
	j.currentOperation = &parser.BoolOperation{}

	val, err := strconv.ParseBool(ctx.GetText())
	if err != nil {
		j.rightOp = nil
		j.setErr(newNestedError(err, "Error converting boolean"))

		return nil
	}

	j.rightOp = val

	return nil
}

// VisitNull records a null literal as the right operand.
func (j *visitor) VisitNull(_ *parser.NullContext) any {
	j.currentOperation = &parser.NullOperation{}
	j.rightOp = nil

	return nil
}

// VisitString records a string literal as the right operand.
func (j *visitor) VisitString(ctx *parser.StringContext) any {
	j.currentOperation = &parser.StringOperation{}
	j.rightOp = getString(ctx.GetText())

	return nil
}

// VisitDouble records a floating-point literal as the right operand.
func (j *visitor) VisitDouble(ctx *parser.DoubleContext) any {
	j.currentOperation = &parser.FloatOperation{}

	val, err := strconv.ParseFloat(ctx.GetText(), 64)
	if err != nil {
		// an unparsable double leaves the operand nil without an error, like the compiled path
		j.rightOp = nil

		return false
	}

	j.rightOp = val

	return nil
}

// VisitVersion records a version literal as the right operand.
func (j *visitor) VisitVersion(ctx *parser.VersionContext) any {
	j.currentOperation = &parser.VersionOperation{}
	j.rightOp = ctx.VERSION().GetText()

	return nil
}

// VisitLong records an integer literal as the right operand.
func (j *visitor) VisitLong(ctx *parser.LongContext) any {
	j.currentOperation = &parser.IntOperation{}

	val, err := strconv.Atoi(ctx.GetText())
	if err != nil {
		j.rightOp = nil
		j.setErr(err)

		return nil
	}

	j.rightOp = val

	return nil
}

// VisitListOfInts records a list of integers as the right operand.
func (j *visitor) VisitListOfInts(ctx *parser.ListOfIntsContext) any {
	j.currentOperation = &parser.IntOperation{}

	return ctx.ListInts().Accept(j)
}

// VisitListInts visits the integer list of a query.
func (j *visitor) VisitListInts(ctx *parser.ListIntsContext) any {
	return ctx.SubListOfInts().Accept(j)
}

// VisitSubListOfInts appends one integer to the right operand list.
func (j *visitor) VisitSubListOfInts(ctx *parser.SubListOfIntsContext) any {
	if j.rightOp == nil {
		j.rightOp = make([]int, 0)
	}

	list := assertSlice[int](j.rightOp)

	val, err := strconv.Atoi(ctx.INT().GetText())
	if err != nil {
		j.setErr(err)

		return nil
	}

	list = append(list, val)
	j.rightOp = list

	if ctx.SubListOfInts() == nil || ctx.SubListOfInts().IsEmpty() {
		return nil
	}

	return ctx.SubListOfInts().Accept(j)
}

// VisitListOfDoubles records a list of floating-point numbers as the right operand.
func (j *visitor) VisitListOfDoubles(ctx *parser.ListOfDoublesContext) any {
	j.currentOperation = &parser.FloatOperation{}

	return ctx.ListDoubles().Accept(j)
}

// VisitListDoubles visits the floating-point list of a query.
func (j *visitor) VisitListDoubles(ctx *parser.ListDoublesContext) any {
	return ctx.SubListOfDoubles().Accept(j)
}

// VisitSubListOfDoubles appends one floating-point number to the right operand list.
func (j *visitor) VisitSubListOfDoubles(ctx *parser.SubListOfDoublesContext) any {
	if j.rightOp == nil {
		j.rightOp = make([]float64, 0)
	}

	list := assertSlice[float64](j.rightOp)

	val, err := strconv.ParseFloat(ctx.DOUBLE().GetText(), 64)
	if err != nil {
		j.setErr(err)

		return nil
	}

	list = append(list, val)
	j.rightOp = list

	if ctx.SubListOfDoubles() == nil || ctx.SubListOfDoubles().IsEmpty() {
		return nil
	}

	return ctx.SubListOfDoubles().Accept(j)
}

// VisitListOfStrings records a list of strings as the right operand.
func (j *visitor) VisitListOfStrings(ctx *parser.ListOfStringsContext) any {
	j.currentOperation = &parser.StringOperation{}

	return ctx.ListStrings().Accept(j)
}

// VisitListStrings visits the string list of a query.
func (j *visitor) VisitListStrings(ctx *parser.ListStringsContext) any {
	return ctx.SubListOfStrings().Accept(j)
}

// VisitSubListOfStrings appends one string to the right operand list.
func (j *visitor) VisitSubListOfStrings(ctx *parser.SubListOfStringsContext) any {
	if j.rightOp == nil {
		j.rightOp = make([]string, 0)
	}

	val := getString(ctx.STRING().GetText())
	list := assertSlice[string](j.rightOp)
	list = append(list, val)
	j.rightOp = list

	if ctx.SubListOfStrings() == nil || ctx.SubListOfStrings().IsEmpty() {
		return nil
	}

	return ctx.SubListOfStrings().Accept(j)
}

func (j *visitor) setDebugErr(err error) {
	j.debugErr = err
}

func (j *visitor) setErr(err error) {
	j.err = err
}

func (j *visitor) hasErr() bool {
	return j.err != nil
}

// recordCompareError stores the error of a comparison: an invalid operation is the error of the rule, the
// other errors are only kept for debugging.
func (j *visitor) recordCompareError(ctx *parser.CompareExpContext, err error) {
	switch {
	case errors.Is(err, parser.ErrInvalidOperation):
		// in case of invalid operation lets rather
		// be conservative and return false because the rule doesn't even make
		// sense. It can be argued that it would be false positive if we were
		// to return true
		j.setErr(err)
		j.setDebugErr(
			newNestedError(err, "Not a valid operation for datatypes").Set(parser.ErrVals{
				errValOperation:     ctx.GetOp().GetTokenType(),
				errValObjectOperand: j.leftOp,
				errValRuleOperand:   j.rightOp,
			}),
		)
	case errors.Is(err, parser.ErrEvalOperandMissing):
		j.setDebugErr(
			newNestedError(err, "Eval operand missing in input object").Set(parser.ErrVals{
				errValAttrPath: ctx.AttrPath().GetText(),
			}),
		)
	default:
		msg := "unknown error"
		if _, ok := errors.AsType[*parser.InvalidOperandError](err); ok {
			msg = "operands are not the right value type"
		}

		j.setDebugErr(
			newNestedError(err, msg).Set(parser.ErrVals{
				errValAttrPath:      ctx.AttrPath().GetText(),
				errValObjectOperand: j.leftOp,
				errValRuleOperand:   j.rightOp,
			}),
		)
	}
}

// compile-time check of the interface implemented by the type.
var _ parser.JsonQueryVisitor = (*visitor)(nil)
