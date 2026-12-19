package jsonkit

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"io"
)

// Marshal, MarshalWrite and Unmarshal are [jsonv2.Marshal], [jsonv2.MarshalWrite] and [jsonv2.Unmarshal] with the
// options of [Wire] (the first two) and of [Lenient] (the last), for the paths that every request goes through. They
// pass the options as arguments of the call, where v2 joins them on its own stack; a set that is built by [Wire] or
// [Lenient] is joined on the heap for each call, which costs an allocation and about 110 bytes. The two forms give the
// same bytes, and a test holds them to it: change the flags of both together.

// Marshal encodes value as [Wire] does.
func Marshal(value any) ([]byte, error) {
	out, err := jsonv2.Marshal(value,
		jsonv2.Deterministic(true),
		jsonv2.FormatNilSliceAsNull(true),
		jsonv2.FormatNilMapAsNull(true),
		jsontext.EscapeForHTML(true),
		jsontext.EscapeForJS(true),
		jsontext.AllowInvalidUTF8(true),
		jsontext.AllowDuplicateNames(true),
		jsontext.PreserveRawStrings(true),
	)
	if err != nil {
		return nil, &DecoderError{Err: err}
	}

	return out, nil
}

// MarshalWireLine is [MarshalLine] with the options of [Wire], passed as arguments like those of [Marshal].
func MarshalWireLine(value any) ([]byte, error) {
	out, err := Marshal(value)
	if err != nil {
		return nil, err
	}

	return append(out, '\n'), nil
}

// MarshalWrite encodes value as [Wire] does, into out.
func MarshalWrite(out io.Writer, value any) error {
	err := jsonv2.MarshalWrite(out, value,
		jsonv2.Deterministic(true),
		jsonv2.FormatNilSliceAsNull(true),
		jsonv2.FormatNilMapAsNull(true),
		jsontext.EscapeForHTML(true),
		jsontext.EscapeForJS(true),
		jsontext.AllowInvalidUTF8(true),
		jsontext.AllowDuplicateNames(true),
		jsontext.PreserveRawStrings(true),
	)
	if err != nil {
		return &DecoderError{Err: err}
	}

	return nil
}

// Unmarshal decodes data as [Lenient] does.
func Unmarshal(data []byte, out any) error {
	err := jsonv2.Unmarshal(data, out,
		jsonv2.MatchCaseInsensitiveNames(true),
		jsontext.AllowDuplicateNames(true),
		jsontext.AllowInvalidUTF8(true),
	)
	if err != nil {
		return &DecoderError{Err: err}
	}

	return nil
}
