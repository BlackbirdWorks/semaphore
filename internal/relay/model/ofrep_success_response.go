package model

import (
	"encoding/json/jsontext"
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
	Value    any            `json:"value,omitzero"`
	Reason   string         `json:"reason"`
	Variant  string         `json:"variant"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// OFREPEvaluateRelayResponse is the OFREP evaluation result of a flag that has no metadata of its own, when the answer
// has keys of the relay to add: they are the fields of a [RelayMetadata], so no map is built. It writes the same bytes
// as an [OFREPEvaluateSuccessResponse] whose metadata is the map of the same keys. It is a type of its own, not an
// interface member of the other, because the encoder copies a value that it finds in an interface into a new one,
// which costs an allocation for every answer.
//
//nolint:govet // fieldalignment: field order is the serialized key order
type OFREPEvaluateRelayResponse struct {
	Key      string         `json:"key"`
	Value    any            `json:"value,omitzero"`
	Reason   string         `json:"reason"`
	Variant  string         `json:"variant"`
	Metadata *RelayMetadata `json:"metadata,omitempty"`
}

// MarshalJSONTo is the streaming method of [OFREPEvaluateSuccessResponse.MarshalJSONTo], for a result of this type.
func (r *OFREPEvaluateRelayResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, ok := r.Value.(flagstate.EncodedValue)
	if !ok || !stored.Held() {
		return errors.ErrUnsupported
	}

	var metadata any
	if r.Metadata != nil && !r.Metadata.Empty() {
		metadata = r.Metadata
	}

	return writeResult(enc, r.Key, r.Reason, r.Variant, metadata, stored, nil)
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

	var metadata any
	if len(r.Metadata) > 0 {
		metadata = r.Metadata
	}

	return writeResult(enc, r.Key, r.Reason, r.Variant, metadata, stored, nil)
}

// writeResult writes an evaluation result in the key order of [OFREPEvaluateSuccessResponse] with the stored value,
// then the error fields of a bulk item when there are some. A nil metadata is not written.
func writeResult(
	enc *jsontext.Encoder, key, reason, variant string, metadata any, stored flagstate.EncodedValue,
	bulk *OFREPFlagBulkEvaluateSuccessResponse,
) error {
	w := flagstate.NewObjectWriter(enc)
	w.Key("key")
	w.String(key)

	// both callers pass a held value: the default encoding handles every other result
	w.Key("value")
	w.Raw(stored.Raw())

	w.Key("reason")
	w.String(reason)
	w.Key("variant")
	w.String(variant)

	if metadata != nil {
		w.Key("metadata")
		w.Any(metadata)
	}

	if bulk != nil {
		if bulk.ErrorCode != "" {
			w.Key("errorCode")
			w.String(bulk.ErrorCode)
		}

		if bulk.ErrorDetails != "" {
			w.Key("errorDetails")
			w.String(bulk.ErrorDetails)
		}
	}

	err := w.End()
	if err != nil {
		return fmt.Errorf("encoding an evaluation result: %w", err)
	}

	return nil
}
