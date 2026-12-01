package parser

import (
	"errors"
	"fmt"
)

// NullOperation compares operands that may be null.
//
// The zero value is the operation that a caller of the package uses: its errors are complete. The compiler of the rules
// makes its operations with compiled set (see compiledOperation): they do not build the error of an operand of the
// wrong type, which would cost allocations on a path that is the normal case of a rule (the context has no such
// attribute, or has another type) and whose error nobody reads, they return errOperand instead, and ProcessDebug
// builds the error with the operation of the zero value when it is asked for.
type NullOperation struct {
	// compiled is set on the operations that the compiler makes, see above. It also says that the string literal on the
	// right of a comparison was lower-cased when the rule was compiled.
	compiled bool
}

// EQ reports whether the left operand is nil.
func (*NullOperation) EQ(left, _ Operand) (bool, error) {
	return left == nil, nil
}

// NE reports whether the left operand is not nil.
func (*NullOperation) NE(left, _ Operand) (bool, error) {
	return left != nil, nil
}

// GT always returns ErrInvalidOperation because null operands cannot be ordered.
func (*NullOperation) GT(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// LT always returns ErrInvalidOperation because null operands cannot be ordered.
func (*NullOperation) LT(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// GE always returns ErrInvalidOperation because null operands cannot be ordered.
func (*NullOperation) GE(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// LE always returns ErrInvalidOperation because null operands cannot be ordered.
func (*NullOperation) LE(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// CO always returns ErrInvalidOperation because null operands cannot be searched.
func (*NullOperation) CO(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// SW always returns ErrInvalidOperation because null operands cannot be searched.
func (*NullOperation) SW(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// EW always returns ErrInvalidOperation because null operands cannot be searched.
func (*NullOperation) EW(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// IN always returns ErrInvalidOperation because null operands cannot be searched.
func (*NullOperation) IN(_, _ Operand) (bool, error) {
	return false, ErrInvalidOperation
}

// errOperand stands for the error of an operand of the wrong type in a compiled operation. It is never returned
// to a caller: the evaluator replaces it with the error of the operation of the zero value, when it is asked for it.
var errOperand = errors.New("operand of the wrong type")

// invalid is the error of an operand of the wrong type, see [NullOperation].
func (o *NullOperation) invalid(val Operand, typeObj any) error {
	if o.compiled {
		return errOperand
	}

	return newInvalidOperandError(val, typeObj)
}

// invalidVersion is the error of a version that does not parse, see [NullOperation].
func (o *NullOperation) invalidVersion(version string, err error) error {
	if o.compiled {
		return errOperand
	}

	return fmt.Errorf(parsingTheVersionQ, version, err)
}
