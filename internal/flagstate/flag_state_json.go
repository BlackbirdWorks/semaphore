package flagstate

import (
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"slices"
)

// flagStates are the states of the flags as the all flags answer holds them (see [AllFlags.MarshalJSONTo]).
type flagStates map[string]*FlagState

// MarshalJSONTo is the streaming method that encoding/json calls (in the Go versions that build it on
// encoding/json/v2). The map is written entry by entry in ascending key order, each state field by field with a value
// of a plain kind or a stored encoding written as a token or as the stored bytes: handed to the generic encoder, each
// value and each metadata map costs it a copy.
func (s flagStates) MarshalJSONTo(enc *jsontext.Encoder) error {
	err := enc.WriteToken(jsontext.BeginObject)
	if err != nil {
		return fmt.Errorf("writing the flag states: %w", err)
	}

	keys := slices.Sorted(maps.Keys(s))

	for _, key := range keys {
		err = enc.WriteToken(jsontext.String(key))
		if err != nil {
			return fmt.Errorf("writing the flag states: %w", err)
		}

		err = encodeState(enc, key, s[key])
		if err != nil {
			return err
		}
	}

	err = enc.WriteToken(jsontext.EndObject)
	if err != nil {
		return fmt.Errorf("writing the flag states: %w", err)
	}

	return nil
}

// encodeState writes the state of a flag as an object, key by key, in the order of the fields of [FlagState].
func encodeState(enc *jsontext.Encoder, key string, state *FlagState) error {
	w := NewObjectWriter(enc)
	w.Key("value")
	w.Value(state.Value)
	w.Key("timestamp")
	w.Int(state.Timestamp)
	w.Key("variationType")
	w.String(state.VariationType)
	w.Key("trackEvents")
	w.Bool(state.TrackEvents)
	w.Key("errorCode")
	w.String(state.ErrorCode)

	if state.ErrorDetails != "" {
		w.Key("errorDetails")
		w.String(state.ErrorDetails)
	}

	w.Key("reason")
	w.String(state.Reason)

	metadata := state.Metadata
	if state.SegmentStatus.Reported() {
		metadata = state.MetadataWithStatus()
	}

	if len(metadata) > 0 {
		w.Key("metadata")
		w.Map(metadata)
	}

	err := w.End()
	if err != nil {
		return fmt.Errorf("encoding the state of %q: %w", key, err)
	}

	return nil
}
