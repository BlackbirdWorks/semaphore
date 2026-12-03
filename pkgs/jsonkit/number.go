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

// writeNumber writes the literal of a [Number]. It is a marshaler of [Wire], not a method of the type, so that every
// method of the type has a value receiver.
func writeNumber(enc *jsontext.Encoder, num Number) error {
	lit := string(num)
	if lit == "" {
		lit = "0"
	}

	if jsontext.Value(lit).Kind() != jsontext.KindNumber || !jsontext.Value(lit).IsValid() {
		return fmt.Errorf("write %q: %w", lit, ErrNotNumber)
	}

	err := enc.WriteValue(jsontext.Value(lit))
	if err != nil {
		return asIs(err)
	}

	return nil
}

// readNumber reads the literal of a JSON number into a [Number]; it is an unmarshaler of [Lenient].
func readNumber(dec *jsontext.Decoder, num *Number) error {
	if dec.PeekKind() == jsontext.KindNull {
		// a null leaves the number as it is, as it did for a json.Number of v1
		_, err := dec.ReadToken()

		return asIs(err)
	}

	if dec.PeekKind() != jsontext.KindNumber {
		return fmt.Errorf("read %v: %w", dec.PeekKind(), ErrNotNumber)
	}

	val, err := dec.ReadValue()
	if err != nil {
		return asIs(err)
	}

	*num = Number(val)

	return nil
}
