package model

import (
	"encoding/json/jsontext"
	"fmt"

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
// method of the embedded result would otherwise be promoted and drop the error fields.
func (r *OFREPFlagBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	return writeResult(enc, r.Key, r.Reason, r.Variant, r.Value, r.Metadata, nil, r)
}

// MarshalJSONTo writes the answer: the items go to the encoder one by one through their own method, where the generic
// encoder would look each of them up by reflection.
func (r *OFREPBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	w := flagstate.NewObjectWriter(enc)
	w.Key("flags")

	if r.Flags == nil {
		w.Value(nil)
	} else {
		err := enc.WriteToken(jsontext.BeginArray)
		if err != nil {
			return fmt.Errorf("encoding the flags of a bulk answer: %w", err)
		}

		for i := range r.Flags {
			err = r.Flags[i].MarshalJSONTo(enc)
			if err != nil {
				return err
			}
		}

		err = enc.WriteToken(jsontext.EndArray)
		if err != nil {
			return fmt.Errorf("encoding the flags of a bulk answer: %w", err)
		}
	}

	if len(r.EventStreams) > 0 {
		w.Key("eventStreams")
		w.Value(r.EventStreams)
	}

	err := w.End()
	if err != nil {
		return fmt.Errorf("encoding a bulk answer: %w", err)
	}

	return nil
}
