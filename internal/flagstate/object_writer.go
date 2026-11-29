package flagstate

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
)

// ObjectWriter writes a JSON object to an encoder, key by key, in the order of the calls. It is how a response writes a
// stored encoding in place of a value without a mirror struct: the keys, their order and the omission of empty fields
// are the caller's, and a value of a plain type goes through the token methods, which do not allocate. The first error
// is kept and every later call does nothing; [ObjectWriter.End] returns it.
type ObjectWriter struct {
	enc *jsontext.Encoder
	err error
}

// NewObjectWriter starts an object on the encoder.
func NewObjectWriter(enc *jsontext.Encoder) *ObjectWriter {
	w := &ObjectWriter{enc: enc}
	w.token(jsontext.BeginObject)

	return w
}

// Key writes the name of the next field.
func (w *ObjectWriter) Key(name string) { w.token(jsontext.String(name)) }

// String writes a string value.
func (w *ObjectWriter) String(value string) { w.token(jsontext.String(value)) }

// Int writes an integer value.
func (w *ObjectWriter) Int(value int64) { w.token(jsontext.Int(value)) }

// Bool writes a boolean value.
func (w *ObjectWriter) Bool(value bool) { w.token(jsontext.Bool(value)) }

// Raw writes bytes that are a valid JSON value as they are.
func (w *ObjectWriter) Raw(value json.RawMessage) {
	if w.err != nil {
		return
	}

	err := w.enc.WriteValue(value)
	if err != nil {
		w.err = fmt.Errorf("writing a stored JSON value: %w", err)
	}
}

// Any encodes a value with the default encoding.
func (w *ObjectWriter) Any(value any) {
	if w.err != nil {
		return
	}

	err := jsonv2.MarshalEncode(w.enc, value)
	if err != nil {
		w.err = fmt.Errorf("encoding a value: %w", err)
	}
}

// End closes the object and returns the first error.
func (w *ObjectWriter) End() error {
	w.token(jsontext.EndObject)

	return w.err
}

func (w *ObjectWriter) token(t jsontext.Token) {
	if w.err != nil {
		return
	}

	err := w.enc.WriteToken(t)
	if err != nil {
		w.err = fmt.Errorf("writing a JSON token: %w", err)
	}
}
