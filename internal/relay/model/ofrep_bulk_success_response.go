package model

import (
	"encoding/json/jsontext"
	"errors"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

// OFREPBulkEvaluateSuccessResponse is the response body of a successful OFREP bulk evaluation.
type OFREPBulkEvaluateSuccessResponse struct {
	Flags        []OFREPFlagBulkEvaluateSuccessResponse `json:"flags"`
	EventStreams []OFREPEventStream                     `json:"eventStreams,omitempty"`
}

// OFREPEventStream describes a stream a provider can subscribe to in order to be notified
// of flag changes instead of polling, as defined by OpenFeature ADR-0008.
type OFREPEventStream struct {
	Type               string `json:"type"`
	URL                string `json:"url"`
	InactivityDelaySec int    `json:"inactivityDelaySec,omitzero"`
}

// OFREPFlagBulkEvaluateSuccessResponse is the result of one flag in an OFREP bulk evaluation.
//
// It repeats the fields of [OFREPEvaluateSuccessResponse] instead of embedding it: encoding/json/v2 does not read a
// struct that embeds a type with marshal methods.
type OFREPFlagBulkEvaluateSuccessResponse struct {
	Key          string         `json:"key"`
	Value        any            `json:"value,omitzero"`
	Reason       string         `json:"reason"`
	Variant      string         `json:"variant"`
	Metadata     map[string]any `json:"metadata,omitempty"`
	ErrorCode    string         `json:"errorCode,omitempty"`
	ErrorDetails string         `json:"errorDetails,omitempty"`
}

// MarshalJSONTo writes the item, see [OFREPEvaluateSuccessResponse.MarshalJSONTo]. It is defined here too because the
// method of the embedded result would otherwise be promoted and drop the error fields. An item with no stored value
// is left to the default encoding of its fields.
func (r *OFREPFlagBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, ok := r.Value.(flagstate.EncodedValue)
	if !ok || !stored.Held() {
		return errors.ErrUnsupported
	}

	item := OFREPEvaluateSuccessResponse{
		Key: r.Key, Value: r.Value, Reason: r.Reason, Variant: r.Variant, Metadata: MapMetadata(r.Metadata),
	}

	return writeResult(enc, &item, stored, r)
}
