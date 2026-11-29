package flagstate

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
)

// flagStates are the states of the flags as the all flags answer holds them (see [AllFlags.MarshalJSONTo]).
type flagStates map[string]FlagState

// MarshalJSONTo is the streaming method that encoding/json calls (in the Go versions that build it on
// encoding/json/v2). A map that holds a state whose value is a stored encoding is written entry by entry, that state
// from a struct that holds the bytes as raw JSON: an interface that holds a value of a type with a method of its own
// costs the encoder two allocations, the raw field none. The keys are in the order the encoder gives them (sorted) and
// the other entries are encoded as they always were. A map with no such state is left to the default encoding (the
// method reports it unsupported before it writes anything), so what it writes and what it allocates are what they
// were.
func (s flagStates) MarshalJSONTo(enc *jsontext.Encoder) error {
	stored := false

	for _, state := range s {
		if _, ok := state.Value.(EncodedValue); ok {
			stored = true

			break
		}
	}

	if !stored {
		return errors.ErrUnsupported
	}

	err := enc.WriteToken(jsontext.BeginObject)
	if err != nil {
		return fmt.Errorf("writing the flag states: %w", err)
	}

	keys := make([]string, 0, len(s))
	for key := range s {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	for _, key := range keys {
		err = enc.WriteToken(jsontext.String(key))
		if err != nil {
			return fmt.Errorf("writing the flag states: %w", err)
		}

		err = encodeState(enc, s, key)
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

// encodeState writes the state of a flag: a state whose value is a stored encoding as an object written key by key,
// any other as it always was. The copy that the usual way takes the address of is made only there, so that the stored
// form allocates nothing for it.
func encodeState(enc *jsontext.Encoder, states flagStates, key string) error {
	state := states[key]

	value, ok := state.Value.(EncodedValue)
	if !ok || !value.Held() {
		plain := state

		err := jsonv2.MarshalEncode(enc, &plain)
		if err != nil {
			return fmt.Errorf("encoding the state of %q: %w", key, err)
		}

		return nil
	}

	w := NewObjectWriter(enc)
	w.Key("value")
	w.Raw(value.Raw())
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

	if len(state.Metadata) > 0 {
		w.Key("metadata")
		w.Any(state.Metadata)
	}

	err := w.End()
	if err != nil {
		return fmt.Errorf("encoding the state of %q: %w", key, err)
	}

	return nil
}
