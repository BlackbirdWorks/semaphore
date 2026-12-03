package jsonkit

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
)

// Literals is the option that makes a JSON number read into an any a [Number], the number as it was written, in place
// of the float64 that v2 reads by default (which loses the spelling, and the digits beyond 2^53). Objects read into
// map[string]any, arrays into []any, and the other values as they are by default. It is the replacement of the
// UseNumber of the decoder of encoding/json (v1).
func Literals() interface{ jsonv2.Options } {
	return jsonv2.WithUnmarshalers(jsonv2.UnmarshalFromFunc(readLiteral))
}

// readLiteral reads one JSON value into an any, a number as a [Number]. A repeated member takes the last value, as v1
// and [Lenient] do.
func readLiteral(dec *jsontext.Decoder, out *any) error {
	return readAny(dec, out, readNumberLiteral)
}

// readFloat reads one JSON value into an any, a number as a float64 as v2 does. A repeated member replaces the earlier
// one, as it did in v1: v2 would merge the two objects, or refuse an object and an array of the same name.
func readFloat(dec *jsontext.Decoder, out *any) error {
	return readAny(dec, out, readNumberFloat)
}

func readNumberLiteral(dec *jsontext.Decoder) (any, error) {
	val, err := dec.ReadValue()
	if err != nil {
		return nil, fmt.Errorf("read number: %w", err)
	}

	return Number(val), nil
}

func readNumberFloat(dec *jsontext.Decoder) (any, error) {
	var num float64

	err := jsonv2.UnmarshalDecode(dec, &num)
	if err != nil {
		return nil, fmt.Errorf("%w", err) // the text of the error is the one of v2 for a float64
	}

	return num, nil
}

// readAny reads one JSON value into an any, a number by the function number.
func readAny(dec *jsontext.Decoder, out *any, number func(*jsontext.Decoder) (any, error)) error {
	switch dec.PeekKind() {
	case jsontext.KindNumber:
		val, err := number(dec)
		if err != nil {
			return err
		}

		*out = val

		return nil
	case jsontext.KindBeginObject:
		return readObject(dec, out, number)
	case jsontext.KindBeginArray:
		return readArray(dec, out, number)
	case jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue, jsontext.KindString, jsontext.KindEndObject,
		jsontext.KindEndArray, jsontext.KindInvalid:
	}

	return readScalar(dec, out)
}

// readScalar reads a string, a bool or a null; any other token is read as nil.
func readScalar(dec *jsontext.Decoder, out *any) error {
	tok, err := dec.ReadToken()
	if err != nil {
		return fmt.Errorf("read value: %w", err)
	}

	switch tok.Kind() {
	case jsontext.KindString:
		*out = tok.String()
	case jsontext.KindTrue, jsontext.KindFalse:
		*out = tok.Bool()
	case jsontext.KindNull, jsontext.KindNumber, jsontext.KindBeginObject, jsontext.KindEndObject,
		jsontext.KindBeginArray, jsontext.KindEndArray, jsontext.KindInvalid:
		*out = nil
	}

	return nil
}

func readObject(dec *jsontext.Decoder, out *any, number func(*jsontext.Decoder) (any, error)) error {
	_, err := dec.ReadToken() // the opening brace
	if err != nil {
		return fmt.Errorf("read object: %w", err)
	}

	obj := map[string]any{}

	for dec.PeekKind() == jsontext.KindString {
		name, nameErr := dec.ReadToken()
		if nameErr != nil {
			return fmt.Errorf("read member name: %w", nameErr)
		}

		key := name.String() // a token is void after the next call of the decoder

		var member any

		err = readAny(dec, &member, number)
		if err != nil {
			return err
		}

		obj[key] = member
	}

	_, err = dec.ReadToken() // the closing brace
	if err != nil {
		return fmt.Errorf("read object end: %w", err)
	}

	*out = obj

	return nil
}

func readArray(dec *jsontext.Decoder, out *any, number func(*jsontext.Decoder) (any, error)) error {
	_, err := dec.ReadToken() // the opening bracket
	if err != nil {
		return fmt.Errorf("read array: %w", err)
	}

	list := []any{}

	for dec.PeekKind() != ']' && dec.PeekKind() != 0 {
		var elem any

		err = readAny(dec, &elem, number)
		if err != nil {
			return err
		}

		list = append(list, elem)
	}

	_, err = dec.ReadToken() // the closing bracket
	if err != nil {
		return fmt.Errorf("read array end: %w", err)
	}

	*out = list

	return nil
}
