package model

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

// OFREPEvaluateSuccessResponse is the OFREP evaluation result (also the bulk result items, whose strong ETag hashes
// the serialized bytes).
//
//nolint:govet // fieldalignment: field order is the serialized key order, which the bulk ETag depends on
type OFREPEvaluateSuccessResponse struct {
	Key      string         `json:"key"`
	Value    any            `json:"value,omitempty"`
	Reason   string         `json:"reason"`
	Variant  string         `json:"variant"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// successWire is an [OFREPEvaluateSuccessResponse] whose value is a stored encoding: the same fields, tags and order,
// with the value as raw JSON (see [OFREPEvaluateSuccessResponse.MarshalJSONTo]).
//
//nolint:govet // fieldalignment: field order is the serialized key order, which the bulk ETag depends on
type successWire struct {
	Key      string          `json:"key"`
	Value    json.RawMessage `json:"value,omitempty"`
	Reason   string          `json:"reason"`
	Variant  string          `json:"variant"`
	Metadata map[string]any  `json:"metadata,omitempty"`
}

// MarshalJSONTo is the streaming method that encoding/json calls (in the Go versions that build it on
// encoding/json/v2). A result whose value is a stored encoding is written from a struct that holds the bytes as raw
// JSON: an interface that holds a value of a type with a method of its own costs the encoder two allocations, the raw
// field none. Any other result is left to the default encoding (the method reports it unsupported before it writes
// anything), so what it writes and what it allocates are what they were.
func (r *OFREPEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, ok := r.Value.(flagstate.EncodedValue)
	if !ok || !stored.Held() {
		return errors.ErrUnsupported
	}

	wire := successWire{Key: r.Key, Value: stored.Raw(), Reason: r.Reason, Variant: r.Variant, Metadata: r.Metadata}

	err := jsonv2.MarshalEncode(enc, &wire)
	if err != nil {
		return fmt.Errorf("encoding an evaluation result: %w", err)
	}

	return nil
}
