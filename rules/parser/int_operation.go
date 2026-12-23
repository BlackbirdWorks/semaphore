package parser

import (
	"cmp"
	"math"
	"slices"
)

const (
	// minInt64Float is -2^63, exactly representable as float64.
	minInt64Float = -0x1p63
	// maxInt64Bound is 2^63, exactly representable as float64; every finite float64 >= it exceeds [math.MaxInt64].
	maxInt64Bound = 0x1p63
)

// IntOperation compares integer operands.
type IntOperation struct {
	NullOperation
}

type numOperand struct {
	i       int64
	f       float64
	isFloat bool
}

// EQ reports whether two integer operands are equal.
func (o *IntOperation) EQ(left, right Operand) (bool, error) {
	if l, okL := left.(int); okL {
		if r, okR := right.(int); okR {
			return l == r, nil
		}
	}

	diff, isNaN, err := o.compare(left, right)
	if err != nil {
		return false, err
	}

	return !isNaN && diff == 0, nil
}

// NE reports whether two integer operands are not equal.
func (o *IntOperation) NE(left, right Operand) (bool, error) {
	if l, okL := left.(int); okL {
		if r, okR := right.(int); okR {
			return l != r, nil
		}
	}

	diff, isNaN, err := o.compare(left, right)
	if err != nil {
		return false, err
	}

	return isNaN || diff != 0, nil
}

// GT reports whether the left operand is greater than the right operand.
func (o *IntOperation) GT(left, right Operand) (bool, error) {
	if l, okL := left.(int); okL {
		if r, okR := right.(int); okR {
			return l > r, nil
		}
	}

	diff, isNaN, err := o.compare(left, right)
	if err != nil {
		return false, err
	}

	return !isNaN && diff > 0, nil
}

// LT reports whether the left operand is less than the right operand.
func (o *IntOperation) LT(left, right Operand) (bool, error) {
	if l, okL := left.(int); okL {
		if r, okR := right.(int); okR {
			return l < r, nil
		}
	}

	diff, isNaN, err := o.compare(left, right)
	if err != nil {
		return false, err
	}

	return !isNaN && diff < 0, nil
}

// GE reports whether the left operand is greater than or equal to the right operand.
func (o *IntOperation) GE(left, right Operand) (bool, error) {
	if l, okL := left.(int); okL {
		if r, okR := right.(int); okR {
			return l >= r, nil
		}
	}

	diff, isNaN, err := o.compare(left, right)
	if err != nil {
		return false, err
	}

	return !isNaN && diff >= 0, nil
}

// LE reports whether the left operand is less than or equal to the right operand.
func (o *IntOperation) LE(left, right Operand) (bool, error) {
	if l, okL := left.(int); okL {
		if r, okR := right.(int); okR {
			return l <= r, nil
		}
	}

	diff, isNaN, err := o.compare(left, right)
	if err != nil {
		return false, err
	}

	return !isNaN && diff <= 0, nil
}

// IN reports whether the left operand is one of the values in the right operand.
func (o *IntOperation) IN(left, right Operand) (bool, error) {
	leftVal, ok := left.(int)
	if !ok {
		return false, o.invalid(left, leftVal)
	}

	rightVal, ok := right.([]int)
	if !ok {
		return false, o.invalid(right, rightVal)
	}

	if slices.Contains(rightVal, leftVal) {
		return true, nil
	}

	return false, nil
}

func (o *IntOperation) compare(left, right Operand) (int, bool, error) {
	if left == nil {
		return 0, false, ErrEvalOperandMissing
	}

	lhs, ok := numericOperand(left)
	if !ok {
		return 0, false, o.invalid(left, 0)
	}

	rhs, ok := numericOperand(right)
	if !ok {
		return 0, false, o.invalid(right, 0)
	}

	diff, isNaN := compareNumeric(lhs, rhs)

	return diff, isNaN, nil
}

func compareNumeric(lhs, rhs numOperand) (int, bool) {
	if (lhs.isFloat && math.IsNaN(lhs.f)) || (rhs.isFloat && math.IsNaN(rhs.f)) {
		return 0, true
	}

	switch {
	case !lhs.isFloat && !rhs.isFloat:
		return cmp.Compare(lhs.i, rhs.i), false
	case lhs.isFloat && rhs.isFloat:
		return cmp.Compare(lhs.f, rhs.f), false
	case lhs.isFloat:
		return cmpFloatInt64(lhs.f, rhs.i), false
	default:
		return -cmpFloatInt64(rhs.f, lhs.i), false
	}
}

func numericOperand(operand Operand) (numOperand, bool) {
	switch val := operand.(type) {
	case int:
		return numOperand{i: int64(val)}, true
	case int32:
		return numOperand{i: int64(val)}, true
	case int64:
		return numOperand{i: val}, true
	case float64:
		return numOperand{f: val, isFloat: true}, true
	}

	return numOperand{}, false
}

func cmpFloatInt64(floatVal float64, intVal int64) int {
	switch {
	case floatVal < minInt64Float:
		return -1
	case floatVal >= maxInt64Bound:
		return 1
	}

	trunc := math.Trunc(floatVal)
	truncInt := int64(trunc)

	switch {
	case truncInt < intVal:
		return -1
	case truncInt > intVal:
		return 1
	case floatVal < trunc:
		return -1
	case floatVal > trunc:
		return 1
	default:
		return 0
	}
}
