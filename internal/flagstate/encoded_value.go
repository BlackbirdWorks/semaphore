package flagstate

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// EncodedValue is the canonical JSON of a variation value, encoded once when the flag is loaded. A response that holds
// it in a value field writes the stored bytes instead of encoding the value again, and the bytes are those that the
// encoder writes for the value (the same key order, number form and escaping). The bytes are immutable and shared by
// every request: nothing writes into them after [EncodeValue] returned. The zero value holds nothing.
//
// It is a single pointer on purpose: a value of this type goes into an interface without an allocation, and the
// encoder calls its method without making a copy to take the address of.
type EncodedValue struct {
	held *encoded
}

type encoded struct {
	raw []byte
}

// EncodeValue encodes a variation value the way a response does. It fails for a value that has no JSON encoding: the
// caller then keeps encoding that value per request, and the request gets the error it always got.
func EncodeValue(value any) (EncodedValue, error) {
	raw, err := jsonv2.Marshal(value, jsonkit.Wire())
	if err != nil {
		return EncodedValue{}, fmt.Errorf("encoding a variation value: %w", err)
	}

	return EncodedValue{held: &encoded{raw: raw}}, nil
}

// Held tells whether the value holds an encoding.
func (e EncodedValue) Held() bool { return e.held != nil }

// Len is the number of bytes the encoding holds.
func (e EncodedValue) Len() int {
	if e.held == nil {
		return 0
	}

	return len(e.held.raw)
}

// ErrNoEncoding is the error of encoding the zero EncodedValue: it holds nothing, so it must not be put in a response.
var ErrNoEncoding = errors.New("the value holds no encoding")

// Raw returns the stored encoding as the raw JSON that a wire struct holds in its value field: the slice is shared and
// read only, and its capacity is its length so that nothing appended to it can write into the stored bytes. It is nil
// for the zero value.
func (e EncodedValue) Raw() jsontext.Value {
	if e.held == nil {
		return nil
	}

	return slices.Clip(e.held.raw)
}

// MarshalJSON returns the stored encoding. The slice is shared: the encoder only reads it.
func (e EncodedValue) MarshalJSON() ([]byte, error) {
	if e.held == nil {
		return nil, ErrNoEncoding
	}

	return e.held.raw, nil
}
