package flagstate

import (
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// stateWire is a [FlagState] whose value is a stored encoding: the same fields, tags and order, with the value as raw
// JSON. The encoder writes a field of this type without the allocations that it makes for an interface that holds a
// value of a type of its own (see [flagStates.MarshalJSONTo]).
//
//nolint:govet // fieldalignment: field order is the key order of the CLI and API output
type stateWire struct {
	Value         json.RawMessage          `json:"value"`
	Timestamp     int64                    `json:"timestamp"`
	VariationType string                   `json:"variationType"`
	TrackEvents   bool                     `json:"trackEvents"`
	ErrorCode     flagdef.ErrorCode        `json:"errorCode"`
	ErrorDetails  string                   `json:"errorDetails,omitempty"`
	Reason        flagdef.ResolutionReason `json:"reason"`
	Metadata      map[string]any           `json:"metadata,omitempty"`
}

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

// encodeState writes the state of a flag: a state whose value is a stored encoding from the raw form, any other as it
// always was. The copy that the usual way takes the address of is made only there, so that the raw form allocates only
// the struct that it encodes.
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

	wire := stateWire{
		Value:         value.Raw(),
		Timestamp:     state.Timestamp,
		VariationType: state.VariationType,
		TrackEvents:   state.TrackEvents,
		ErrorCode:     state.ErrorCode,
		ErrorDetails:  state.ErrorDetails,
		Reason:        state.Reason,
		Metadata:      state.Metadata,
	}

	err := jsonv2.MarshalEncode(enc, &wire)
	if err != nil {
		return fmt.Errorf("encoding the state of %q: %w", key, err)
	}

	return nil
}
