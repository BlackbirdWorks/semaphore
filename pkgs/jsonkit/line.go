package jsonkit

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
)

// MarshalLine is [jsonv2.Marshal] with a newline after the value, the form that the Encode of encoding/json (v1)
// wrote and that clients of the relay were served: one document, one line, in a single piece (a value that cannot be
// encoded leaves nothing behind).
func MarshalLine(value any, opts jsonv2.Options) ([]byte, error) {
	out, err := jsonv2.Marshal(value, opts)
	if err != nil {
		return nil, fmt.Errorf("marshal JSON line: %w", err)
	}

	return append(out, '\n'), nil
}

// Valid reports whether data is one JSON value, as the Valid of encoding/json (v1) does: the syntax is checked, a
// repeated member name and invalid UTF-8 are not refused.
func Valid(data []byte) bool {
	return jsontext.Value(data).IsValid(Lenient())
}
