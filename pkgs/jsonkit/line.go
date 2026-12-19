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

// DecoderError is an error of the decoder or the encoder of v2 that is passed on with its own text: v2 passes a syntax
// error on as it is and words the others with the Go type and the path of the value, so the text that a client reads
// is the one of v2 and not a second one in front of it. It unwraps to the error of v2, so [errors.As] finds the
// syntactic and the semantic errors of the package.
type DecoderError struct {
	Err error
}

// Error returns the text of the error of v2.
func (e *DecoderError) Error() string { return e.Err.Error() }

// Unwrap returns the error of v2.
func (e *DecoderError) Unwrap() error { return e.Err }
