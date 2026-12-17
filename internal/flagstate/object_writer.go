package flagstate

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"math"
	"slices"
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
func NewObjectWriter(enc *jsontext.Encoder) ObjectWriter {
	w := ObjectWriter{enc: enc}
	w.token(jsontext.BeginObject)

	return w
}

// Encoder is the encoder that the writer writes to.
func (w *ObjectWriter) Encoder() *jsontext.Encoder { return w.enc }

// Key writes the name of the next field.
func (w *ObjectWriter) Key(name string) { w.token(jsontext.String(name)) }

// String writes a string value.
func (w *ObjectWriter) String(value string) { w.token(jsontext.String(value)) }

// Int writes an integer value.
func (w *ObjectWriter) Int(value int64) { w.token(jsontext.Int(value)) }

// Bool writes a boolean value.
func (w *ObjectWriter) Bool(value bool) { w.token(jsontext.Bool(value)) }

// Raw writes bytes that are a valid JSON value as they are.
func (w *ObjectWriter) Raw(value jsontext.Value) {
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

// Map writes a JSON object of the members of the map in ascending key order (the order of the stock encoder with
// Deterministic), a nil map as null. A member of a plain type goes through the token methods; any other value is
// encoded as [ObjectWriter.Any] does. The stock encoder makes two copies of a map to read it, which is why the common
// kinds are written here.
func (w *ObjectWriter) Map(members map[string]any) {
	if w.err != nil {
		return
	}

	if members == nil {
		w.token(jsontext.Null)

		return
	}

	var scratch [16]string

	keys := scratch[:0]
	for key := range members {
		keys = append(keys, key)
	}

	slices.Sort(keys)
	w.token(jsontext.BeginObject)

	for _, key := range keys {
		w.token(jsontext.String(key))
		w.Value(members[key])
	}

	w.token(jsontext.EndObject)
}

// Value writes a value: the plain kinds and a stored encoding without boxing, any other with the default encoding.
func (w *ObjectWriter) Value(value any) {
	encoded, isEncoded := value.(EncodedValue)
	if !isEncoded {
		w.plain(value)

		return
	}

	if !encoded.Held() {
		if w.err == nil {
			w.err = ErrNoEncoding
		}

		return
	}

	w.Raw(encoded.Raw())
}

// End closes the object and returns the first error.
func (w *ObjectWriter) End() error {
	w.token(jsontext.EndObject)

	return w.err
}

func (w *ObjectWriter) plain(value any) {
	switch typed := value.(type) {
	case nil:
		w.token(jsontext.Null)
	case bool:
		w.token(jsontext.Bool(typed))
	case string:
		w.token(jsontext.String(typed))
	case int:
		w.token(jsontext.Int(int64(typed)))
	case int64:
		w.token(jsontext.Int(typed))
	case uint64:
		w.token(jsontext.Uint(typed))
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			// the token form of these is a string: the default encoding refuses them, as it always did
			w.Any(value)

			return
		}

		w.token(jsontext.Float(typed))
	case map[string]any:
		w.Map(typed)
	case []any:
		w.list(typed)
	default:
		w.Any(value)
	}
}

// list writes a list of values; a nil list is null, as the default encoding of the wire options writes it.
func (w *ObjectWriter) list(items []any) {
	if items == nil {
		w.token(jsontext.Null)

		return
	}

	w.token(jsontext.BeginArray)

	for _, item := range items {
		w.Value(item)
	}

	w.token(jsontext.EndArray)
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
