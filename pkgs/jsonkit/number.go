package jsonkit

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"
)

// ErrNotNumber is the error of a [Number] that is read from, or written as, something that is not a JSON number.
var ErrNotNumber = errors.New("not a JSON number")

// Number is a JSON number kept as it was written: "1.0" stays "1.0", "1e3" stays "1e3", and a number beyond int64 or
// float64 keeps every digit. It writes and reads that literal unchanged. The empty Number is written as 0.
type Number string

// String is the literal.
func (n Number) String() string { return string(n) }

// Int64 is the number as an int64; it fails for a fraction, an exponent or a value out of range.
func (n Number) Int64() (int64, error) {
	val, err := strconv.ParseInt(string(n), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("number %q as int64: %w", string(n), err)
	}

	return val, nil
}

// Float64 is the number as a float64; it fails for a value out of range.
func (n Number) Float64() (float64, error) {
	val, err := strconv.ParseFloat(string(n), 64)
	if err != nil {
		return 0, fmt.Errorf("number %q as float64: %w", string(n), err)
	}

	return val, nil
}

// MarshalJSONTo writes the literal.
func (n Number) MarshalJSONTo(enc *jsontext.Encoder) error {
	lit := string(n)
	if lit == "" {
		lit = "0"
	}

	if jsontext.Value(lit).Kind() != '0' || !jsontext.Value(lit).IsValid() {
		return fmt.Errorf("write %q: %w", lit, ErrNotNumber)
	}

	err := enc.WriteValue(jsontext.Value(lit))
	if err != nil {
		return fmt.Errorf("write number: %w", err)
	}

	return nil
}

// UnmarshalJSONFrom reads the literal of a JSON number.
func (n *Number) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if dec.PeekKind() != '0' {
		return fmt.Errorf("read %v: %w", dec.PeekKind(), ErrNotNumber)
	}

	val, err := dec.ReadValue()
	if err != nil {
		return fmt.Errorf("read number: %w", err)
	}

	*n = Number(val)

	return nil
}
