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
func Literals() jsonv2.Options {
	return jsonv2.WithUnmarshalers(jsonv2.UnmarshalFromFunc(readLiteral))
}

// readLiteral reads one JSON value into an any. A repeated member takes the last value, as v1 and [Lenient] do.
func readLiteral(dec *jsontext.Decoder, out *any) error {
	switch dec.PeekKind() {
	case '0':
		val, err := dec.ReadValue()
		if err != nil {
			return fmt.Errorf("read number: %w", err)
		}

		*out = Number(val)

		return nil
	case '{':
		return readObject(dec, out)
	case '[':
		return readArray(dec, out)
	default:
		tok, err := dec.ReadToken()
		if err != nil {
			return fmt.Errorf("read value: %w", err)
		}

		switch tok.Kind() {
		case '"':
			*out = tok.String()
		case 't', 'f':
			*out = tok.Bool()
		default:
			*out = nil
		}

		return nil
	}
}

func readObject(dec *jsontext.Decoder, out *any) error {
	_, err := dec.ReadToken() // the opening brace
	if err != nil {
		return fmt.Errorf("read object: %w", err)
	}

	obj := map[string]any{}

	for dec.PeekKind() == '"' {
		name, nameErr := dec.ReadToken()
		if nameErr != nil {
			return fmt.Errorf("read member name: %w", nameErr)
		}

		key := name.String() // a token is void after the next call of the decoder

		var member any

		err = readLiteral(dec, &member)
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

func readArray(dec *jsontext.Decoder, out *any) error {
	_, err := dec.ReadToken() // the opening bracket
	if err != nil {
		return fmt.Errorf("read array: %w", err)
	}

	list := []any{}

	for dec.PeekKind() != ']' && dec.PeekKind() != 0 {
		var elem any

		err = readLiteral(dec, &elem)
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
