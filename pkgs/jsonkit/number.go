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
// float64 keeps every digit. [Wire] writes and [Lenient] reads that literal unchanged. The empty Number is written
// as 0.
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

// MarshalJSON writes the literal. The empty Number is written as 0. It is a method of the type, so that no option has
// to carry it: an option that carries a function makes v2 build its table of marshalers for each call that builds the
// option anew.
func (n Number) MarshalJSON() ([]byte, error) {
	lit := string(n)
	if lit == "" {
		lit = "0"
	}

	if jsontext.Value(lit).Kind() != jsontext.KindNumber || !jsontext.Value(lit).IsValid() {
		return nil, fmt.Errorf("write %q: %w", lit, ErrNotNumber)
	}

	return []byte(lit), nil
}

// UnmarshalJSON reads the literal of a JSON number. A null leaves the number as it is, as it did for a json.Number of
// v1.
func (n *Number) UnmarshalJSON(data []byte) error {
	value := jsontext.Value(data)

	switch value.Kind() {
	case jsontext.KindNull:
		return nil
	case jsontext.KindNumber:
		*n = Number(data)

		return nil
	case jsontext.KindInvalid, jsontext.KindFalse, jsontext.KindTrue, jsontext.KindString, jsontext.KindBeginObject,
		jsontext.KindEndObject, jsontext.KindBeginArray, jsontext.KindEndArray:
	}

	return fmt.Errorf("read %v: %w", value.Kind(), ErrNotNumber)
}
