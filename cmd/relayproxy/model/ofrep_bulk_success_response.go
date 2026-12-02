package model

import (
	"encoding/json/jsontext"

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
//
//nolint:govet // fieldalignment: field order is the serialized key order, which the bulk ETag depends on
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
// method of the embedded result would otherwise be promoted and drop the error fields. It writes every item itself,
// stored value or not: encoding/json/v2 does not encode a struct that embeds a type with marshal methods by default.
func (r *OFREPFlagBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored, _ := r.Value.(flagstate.EncodedValue)
	item := OFREPEvaluateSuccessResponse{
		Key: r.Key, Value: r.Value, Reason: r.Reason, Variant: r.Variant, Metadata: r.Metadata,
	}

	return writeResult(enc, &item, stored, r)
}
