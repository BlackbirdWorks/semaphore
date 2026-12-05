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
	Key      string        `json:"key"`
	Value    any           `json:"value,omitzero"`
	Reason   string        `json:"reason"`
	Variant  string        `json:"variant"`
	Metadata OFREPMetadata `json:"metadata,omitempty"`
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

	return writeResult(enc, r, stored, nil)
}

// writeResult writes an evaluation result in the key order of [OFREPEvaluateSuccessResponse] with the stored value,
// then the error fields of a bulk item when there are some.
func writeResult(
	enc *jsontext.Encoder, r *OFREPEvaluateSuccessResponse, stored flagstate.EncodedValue,
	bulk *OFREPFlagBulkEvaluateSuccessResponse,
) error {
	w := flagstate.NewObjectWriter(enc)
	w.Key("key")
	w.String(r.Key)

	// both callers pass a held value: the default encoding handles every other result
	w.Key("value")
	w.Raw(stored.Raw())

	w.Key("reason")
	w.String(r.Reason)
	w.Key("variant")
	w.String(r.Variant)

	if !isEmptyMetadata(r.Metadata) {
		w.Key("metadata")
		w.Any(r.Metadata)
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
