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
	if res, ok, err := o.asciiMatch(left, right, matchEqual); ok || err != nil {
		return res, err
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return l == r, nil
}

// NE reports whether two string operands are not equal.
func (o *StringOperation) NE(left, right Operand) (bool, error) {
	if res, ok, err := o.asciiMatch(left, right, matchEqual); ok || err != nil {
		return !res, err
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
	if res, ok, err := o.asciiMatch(left, right, matchPrefix); ok || err != nil {
		return res, err
	}

	l, r, err := o.get(left, right)
	if err != nil {
		return false, err
	}

	return strings.HasPrefix(l, r), nil
}

// EW reports whether the left string operand ends with the right one.
func (o *StringOperation) EW(left, right Operand) (bool, error) {
	if res, ok, err := o.asciiMatch(left, right, matchSuffix); ok || err != nil {
		return res, err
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
// ASCII: the bytes are folded one by one while they are compared. ok is false when an operand is not ASCII (or is
// not valid UTF-8): the caller takes the path of the Unicode case folding then. An error of the operands comes back
// with ok false and the caller's path reports it, so the errors stay those of [StringOperation.get].
func (o *StringOperation) asciiMatch(left, right Operand, kind matchKind) (match, ok bool, err error) {
	l, lok := left.(string)
	r, rok := right.(string)

	if !lok || !rok || !isASCII(l) || !isASCII(r) {
		return false, false, nil
	}

	// the literal of a compiled rule was lower-cased once, when the rule was compiled: only the left folds
	foldRight := !o.compiled

	switch kind {
	case matchPrefix:
		if len(l) < len(r) {
			return false, true, nil
		}

		l = l[:len(r)]
	case matchSuffix:
		if len(l) < len(r) {
			return false, true, nil
		}

		l = l[len(l)-len(r):]
	case matchEqual:
		if len(l) != len(r) {
			return false, true, nil
		}
	}

	for i := range len(l) {
		a, b := l[i], r[i]
		if 'A' <= a && a <= 'Z' {
			a += 'a' - 'A'
		}

		if foldRight && 'A' <= b && b <= 'Z' {
			b += 'a' - 'A'
		}

		if a != b {
			return false, true, nil
		}
	}

	return true, true, nil
}

func isASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}

	return true
}
