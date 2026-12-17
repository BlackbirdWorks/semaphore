package parser

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// StringOperation compares string operands.
type StringOperation struct {
	NullOperation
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
	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l > r, nil
}

// LT reports whether the left string operand sorts before the right one.
func (o *StringOperation) LT(left, right Operand) (bool, error) {
	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l < r, nil
}

// GE reports whether the left string operand sorts at or after the right one.
func (o *StringOperation) GE(left, right Operand) (bool, error) {
	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l >= r, nil
}

// LE reports whether the left string operand sorts at or before the right one.
func (o *StringOperation) LE(left, right Operand) (bool, error) {
	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l <= r, nil
}

// CO reports whether the left string operand contains the right one.
func (o *StringOperation) CO(left, right Operand) (bool, error) {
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
func (o *StringOperation) asciiMatch(left, right Operand, kind matchKind) (bool, bool) {
	lhs, lok := left.(string)
	rhs, rok := right.(string)

	if !lok || !rok || !isASCII(lhs) || !isASCII(rhs) {
		return false, false
	}

	switch {
	case len(lhs) < len(rhs) || kind == matchEqual && len(lhs) != len(rhs):
		return false, true
	case kind == matchPrefix:
		lhs = lhs[:len(rhs)]
	case kind == matchSuffix:
		lhs = lhs[len(lhs)-len(rhs):]
	}

	// the literal of a compiled rule was lower-cased once, when the rule was compiled: only the left folds
	return foldedEqual(lhs, rhs, !o.compiled), true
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
