package parser

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// StringOperation compares string operands.
type StringOperation struct {
	NullOperation

	// rhsASCII is set by the compiler when the string literal on the right of the comparison is ASCII: the operation
	// does not scan it on every call.
	rhsASCII bool
}

// EQ reports whether two string operands are equal.
func (o *StringOperation) EQ(left, right Operand) (bool, error) {
	if res, ok := o.asciiMatch(left, right, matchEqual); ok {
		return res, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l == r, nil
}

// NE reports whether two string operands are not equal.
func (o *StringOperation) NE(left, right Operand) (bool, error) {
	if res, ok := o.asciiMatch(left, right, matchEqual); ok {
		return !res, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l != r, nil
}

// GT reports whether the left string operand sorts after the right one.
func (o *StringOperation) GT(left, right Operand) (bool, error) {
	if c, ok := o.asciiCompare(left, right); ok {
		return c > 0, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l > r, nil
}

// LT reports whether the left string operand sorts before the right one.
func (o *StringOperation) LT(left, right Operand) (bool, error) {
	if c, ok := o.asciiCompare(left, right); ok {
		return c < 0, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l < r, nil
}

// GE reports whether the left string operand sorts at or after the right one.
func (o *StringOperation) GE(left, right Operand) (bool, error) {
	if c, ok := o.asciiCompare(left, right); ok {
		return c >= 0, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l >= r, nil
}

// LE reports whether the left string operand sorts at or before the right one.
func (o *StringOperation) LE(left, right Operand) (bool, error) {
	if c, ok := o.asciiCompare(left, right); ok {
		return c <= 0, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l <= r, nil
}

// CO reports whether the left string operand contains the right one.
func (o *StringOperation) CO(left, right Operand) (bool, error) {
	if res, ok := o.asciiContains(left, right); ok {
		return res, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return strings.Contains(l, r), nil
}

// SW reports whether the left string operand starts with the right one.
func (o *StringOperation) SW(left, right Operand) (bool, error) {
	if res, ok := o.asciiMatch(left, right, matchPrefix); ok {
		return res, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return strings.HasPrefix(l, r), nil
}

// EW reports whether the left string operand ends with the right one.
func (o *StringOperation) EW(left, right Operand) (bool, error) {
	if res, ok := o.asciiMatch(left, right, matchSuffix); ok {
		return res, nil
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return strings.HasSuffix(l, r), nil
}

// IN reports whether the left string operand is one of the values in the right operand.
func (o *StringOperation) IN(left, right Operand) (bool, error) {
	leftVal, err := o.getString(left)
	if err != nil {
		return false, err
	}

	rightVal, ok := right.([]string)
	if !ok {
		return ok, o.invalid(right, rightVal)
	}

	if slices.Contains(rightVal, leftVal) {
		return true, nil
	}

	return false, nil
}

func (o *StringOperation) getString(operand Operand) (string, error) {
	switch opVal := operand.(type) {
	case string:
		return opVal, nil
	case fmt.Stringer:
		return opVal.String(), nil
	default:
		return "", o.invalid(operand, opVal)
	}
}

func (o *StringOperation) get(left, right Operand) (string, string, error) {
	if left == nil {
		return "", "", ErrEvalOperandMissing
	}

	leftVal, err := o.getString(left)
	if err != nil {
		return "", "", err
	}

	rightVal, err := o.getString(right)
	if err != nil {
		return "", "", err
	}

	// the literal of a compiled rule was lower-cased once, when the rule was compiled
	if o.compiled {
		return strings.ToLower(leftVal), rightVal, nil
	}

	return strings.ToLower(leftVal), strings.ToLower(rightVal), nil
}

type matchKind int

const (
	matchEqual matchKind = iota
	matchPrefix
	matchSuffix
)

// asciiMatch answers EQ, SW and EW without the lower-cased copies of [StringOperation.get] when both operands are
// ASCII strings: the bytes are folded one by one while they are compared. ok is false when an operand is not an
// ASCII string (it is not a string, or has a byte of 0x80 or more, valid UTF-8 or not): the caller takes the path
// of the Unicode case folding then, which also reports the errors of the operands.
//
// The Unicode folding maps the runes one by one, and an ASCII byte is a rune of its own whatever surrounds it, which
// is a rune of one byte again. So SW and EW only need the bytes that they compare to be ASCII: the window of the
// left operand that is as long as the right one, the start for SW and the end for EW. Anything else of the left
// operand cannot change those bytes of the folded string.
func (o *StringOperation) asciiMatch(left, right Operand, kind matchKind) (bool, bool) {
	lhs, lok := left.(string)
	rhs, rok := right.(string)

	if !lok || !rok {
		return false, false
	}

	return o.asciiMatchStrings(lhs, rhs, kind)
}

// asciiMatchStrings is [StringOperation.asciiMatch] for operands that are known to be strings.
func (o *StringOperation) asciiMatchStrings(lhs, rhs string, kind matchKind) (bool, bool) {
	if !o.rightASCII(rhs) {
		return false, false
	}

	switch {
	case kind == matchEqual:
		// the folded left may be as long as the right one whatever its length (the Kelvin sign folds to "k"):
		// every byte of it is read
		if !isASCII(lhs) {
			return false, false
		}

		if len(lhs) != len(rhs) {
			return false, true
		}
	case len(lhs) < len(rhs):
		// the folded left is not shorter than the ASCII bytes it starts with, so this is false when it is ASCII
		if !isASCII(lhs) {
			return false, false
		}

		return false, true
	case kind == matchPrefix:
		lhs = lhs[:len(rhs)]
	default:
		lhs = lhs[len(lhs)-len(rhs):]
	}

	if kind != matchEqual && !isASCII(lhs) {
		return false, false
	}

	// the literal of a compiled rule was lower-cased once, when the rule was compiled: only the left folds
	return foldedEqual(lhs, rhs, !o.compiled), true
}

// rightASCII reports whether the right operand is ASCII: known when the rule was compiled, else read.
func (o *StringOperation) rightASCII(rhs string) bool {
	return o.rhsASCII || isASCII(rhs)
}

// asciiCompare orders two strings as the lower-cased strings of [StringOperation.get] sort, without the copies, when
// the bytes that decide the order are ASCII: the result is negative, zero or positive. ok is false when an operand
// is not a string, or a byte of 0x80 or more comes before the order is known; the caller takes the Unicode path
// then. Folding keeps ASCII bytes where they are, so the first difference decides, and when one string is the
// start of the other the longer one is later (a rune never folds to nothing).
func (o *StringOperation) asciiCompare(left, right Operand) (int, bool) {
	lhs, lok := left.(string)
	rhs, rok := right.(string)

	if !lok || !rok {
		return 0, false
	}

	return o.asciiCompareStrings(lhs, rhs)
}

// asciiCompareStrings is [StringOperation.asciiCompare] for operands that are known to be strings.
func (o *StringOperation) asciiCompareStrings(lhs, rhs string) (int, bool) {
	foldRight := !o.compiled
	n := min(len(lhs), len(rhs))

	for i := range n {
		leftByte, rightByte := lhs[i], rhs[i]
		if leftByte >= utf8.RuneSelf || rightByte >= utf8.RuneSelf {
			return 0, false
		}

		leftByte = lowerASCII(leftByte)
		if foldRight {
			rightByte = lowerASCII(rightByte)
		}

		if leftByte != rightByte {
			return int(leftByte) - int(rightByte), true
		}
	}

	return len(lhs) - len(rhs), true
}

// containsBuffer is the size of the buffers that [StringOperation.asciiContains] folds into, on the stack.
const containsBuffer = 256

// asciiContains answers CO for two ASCII strings with no allocation: they are folded into buffers on the stack and
// searched there. ok is false when an operand is not an ASCII string, or one of them is longer than the buffers;
// the caller takes the Unicode path then.
func (o *StringOperation) asciiContains(left, right Operand) (bool, bool) {
	lhs, lok := left.(string)
	rhs, rok := right.(string)

	if !lok || !rok || len(lhs) > containsBuffer || len(rhs) > containsBuffer || !o.rightASCII(rhs) || !isASCII(lhs) {
		return false, false
	}

	var haystack, needle [containsBuffer]byte

	for i := range len(lhs) {
		haystack[i] = lowerASCII(lhs[i])
	}

	for i := range len(rhs) {
		needle[i] = lowerASCII(rhs[i])
	}

	return bytes.Contains(haystack[:len(lhs)], needle[:len(rhs)]), true
}

// foldedEqual compares two ASCII strings of the same length, folding the upper case letters of the left one, and
// of the right one when foldRight is set.
func foldedEqual(lhs, rhs string, foldRight bool) bool {
	for i := range len(lhs) {
		lc, rc := lowerASCII(lhs[i]), rhs[i]
		if foldRight {
			rc = lowerASCII(rc)
		}

		if lc != rc {
			return false
		}
	}

	return true
}

func lowerASCII(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + 'a' - 'A'
	}

	return c
}

func isASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}

	return true
}

// compareStrings answers the operator opType for two strings without boxing them, when the answer is known from their
// ASCII bytes: the same answers as the methods of the operators give, which take their ASCII paths first. ok is false
// when the answer needs the Unicode path, or for an operator that has no such path (IN, CO): the caller then calls
// the operator with the operands as values.
func (o *StringOperation) compareStrings(opType int, lhs, rhs string) (bool, bool) {
	switch opType {
	case JsonQueryParserEQ:
		return o.asciiMatchStrings(lhs, rhs, matchEqual)
	case JsonQueryParserNE:
		equal, known := o.asciiMatchStrings(lhs, rhs, matchEqual)

		return !equal, known
	case JsonQueryParserSW:
		return o.asciiMatchStrings(lhs, rhs, matchPrefix)
	case JsonQueryParserEW:
		return o.asciiMatchStrings(lhs, rhs, matchSuffix)
	case JsonQueryParserGT, JsonQueryParserLT, JsonQueryParserGE, JsonQueryParserLE:
		order, known := o.asciiCompareStrings(lhs, rhs)
		if !known {
			return false, false
		}

		switch opType {
		case JsonQueryParserGT:
			return order > 0, true
		case JsonQueryParserLT:
			return order < 0, true
		case JsonQueryParserGE:
			return order >= 0, true
		default:
			return order <= 0, true
		}
	}

	return false, false
}
