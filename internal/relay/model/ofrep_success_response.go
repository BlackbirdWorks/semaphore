package model

import (
	"encoding/json/jsontext"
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
	return writeResult(enc, r.Key, r.Reason, r.Variant, r.Value, nil, r.Metadata, nil)
}

// MarshalJSONTo is the streaming method that encoding/json calls (in the Go versions that build it on
// encoding/json/v2). It writes the fields as tokens: a value of a plain kind or a stored encoding and the metadata go
// straight to the encoder, where the generic encoder makes a copy of each value and each map to read it.
func (r *OFREPEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	return writeResult(enc, r.Key, r.Reason, r.Variant, r.Value, r.Metadata, nil, nil)
}

// writeResult writes an evaluation result in the key order of [OFREPEvaluateSuccessResponse], then the error fields of
// a bulk item when there are some. A nil value and an empty metadata are not written.
func writeResult(
	enc *jsontext.Encoder, key, reason, variant string, value any, metadata map[string]any, relay *RelayMetadata,
	bulk *OFREPFlagBulkEvaluateSuccessResponse,
) error {
	w := flagstate.NewObjectWriter(enc)
	w.Key("key")
	w.String(key)

	if value != nil {
		w.Key("value")
		w.Value(value)
	}

	w.Key("reason")
	w.String(reason)
	w.Key("variant")
	w.String(variant)

	if len(metadata) > 0 {
		w.Key("metadata")
		w.Map(metadata)
	}

	if relay != nil && !relay.Empty() {
		w.Key("metadata")

		err := relay.writeTo(&w)
		if err != nil {
			return err
		}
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
