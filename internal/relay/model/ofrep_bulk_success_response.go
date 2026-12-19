package model

import (
	"encoding/json/jsontext"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

// OFREPBulkEvaluateSuccessResponse is the response body of a successful OFREP bulk evaluation.
type OFREPBulkEvaluateSuccessResponse struct {
	// Source, when set, writes the items in place of Flags: each item goes to the encoder as it is evaluated, so the
	// answer holds no table of them.
	Source       BulkItemSource                         `json:"-"`
	Flags        []OFREPFlagBulkEvaluateSuccessResponse `json:"flags"`
	EventStreams []OFREPEventStream                     `json:"eventStreams,omitempty"`
}

// BulkItemSource writes the items of a bulk answer to the encoder, in ascending key order.
type BulkItemSource func(enc *jsontext.Encoder) error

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
	// Relay is the metadata of an item whose flag has no metadata of its own to write beyond the name of the rule and
	// the keys of the relay: it is written in place of Metadata, which is then nil, and builds no map.
	Relay RelayMetadata `json:"-"`
}

// MarshalJSONTo writes the item, see [OFREPEvaluateSuccessResponse.MarshalJSONTo]. It is defined here too because the
// method of the embedded result would otherwise be promoted and drop the error fields.
func (r *OFREPFlagBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	return writeResult(enc, r.Key, r.Reason, r.Variant, r.Value, r.Metadata, &r.Relay, r)
}

// MarshalJSONTo writes the answer: the items go to the encoder one by one through their own method, where the generic
// encoder would look each of them up by reflection.
func (r *OFREPBulkEvaluateSuccessResponse) MarshalJSONTo(enc *jsontext.Encoder) error {
	w := flagstate.NewObjectWriter(enc)
	w.Key("flags")

	err := r.writeFlags(enc, &w)
	if err != nil {
		return err
	}

	if len(r.EventStreams) > 0 {
		w.Key("eventStreams")

		err = writeEventStreams(enc, r.EventStreams)
		if err != nil {
			return err
		}
	}

	err = w.End()
	if err != nil {
		return fmt.Errorf("encoding a bulk answer: %w", err)
	}

	return nil
}

// writeEventStreams writes the streams as tokens, in the order and with the omissions of the JSON tags of
// [OFREPEventStream].
func writeEventStreams(enc *jsontext.Encoder, streams []OFREPEventStream) error {
	err := enc.WriteToken(jsontext.BeginArray)
	if err != nil {
		return fmt.Errorf("encoding the event streams of a bulk answer: %w", err)
	}

	for i := range streams {
		w := flagstate.NewObjectWriter(enc)
		w.Key("type")
		w.String(streams[i].Type)
		w.Key("url")
		w.String(streams[i].URL)

		if streams[i].InactivityDelaySec != 0 {
			w.Key("inactivityDelaySec")
			w.Int(int64(streams[i].InactivityDelaySec))
		}

		err = w.End()
		if err != nil {
			return fmt.Errorf("encoding the event streams of a bulk answer: %w", err)
		}
	}

	err = enc.WriteToken(jsontext.EndArray)
	if err != nil {
		return fmt.Errorf("encoding the event streams of a bulk answer: %w", err)
	}

	return nil
}

// writeFlags writes the value of the key "flags": the items of the source, or those of the table, or null for none.
func (r *OFREPBulkEvaluateSuccessResponse) writeFlags(enc *jsontext.Encoder, w *flagstate.ObjectWriter) error {
	if r.Source == nil && r.Flags == nil {
		w.Value(nil)

		return nil
	}

	err := enc.WriteToken(jsontext.BeginArray)
	if err != nil {
		return fmt.Errorf("encoding the flags of a bulk answer: %w", err)
	}

	if r.Source != nil {
		err = r.Source(enc)
		if err != nil {
			return err
		}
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

	return nil
}
