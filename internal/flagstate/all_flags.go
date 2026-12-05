package flagstate

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// AllFlags is a snapshot of the state of multiple feature flags with regard to a specific user.
// This is the return type of the AllFlagsState method of the client.
// Serializing this object to JSON MarshalJSON() will produce a JSON you can sent to your front-end.
//
//nolint:recvcheck // MarshalJSON uses a value receiver for json.Marshal when AllFlags is passed by value.
type AllFlags struct {
	// flags is the state of every flag by name. The states are held by pointer, so that the encoder walks them in place
	// instead of copying each one to encode it. A state belongs to this value (the request's own, never shared).
	flags map[string]*FlagState

	// slab is the memory of the states: they are made in blocks, not one by one.
	slab []FlagState

	// Valid if false it means there was an error (such as the data store not being available),
	// in which case no flag data is in this object.
	valid bool
}

// NewAllFlags will create a new AllFlags for a specific user.
// It sets valid to true, because until we have an error everything is valid.
func NewAllFlags() AllFlags { return NewAllFlagsSized(0) }

// NewAllFlagsSized is [NewAllFlags] for a caller that knows how many flags it adds: the table is made once, at that
// size, and does not grow flag by flag.
func NewAllFlagsSized(size int) AllFlags {
	return AllFlags{
		valid: true,
		flags: make(map[string]*FlagState, size),
		slab:  make([]FlagState, 0, size),
	}
}

// AddFlag is adding a flag in the list for the specific user. The state is copied: the caller keeps its own.
func (a *AllFlags) AddFlag(flagKey string, state *FlagState) {
	if len(a.slab) == cap(a.slab) {
		// a block that is full is left to the states that point into it, and a new one is made
		a.slab = make([]FlagState, 0, max(minSlab, len(a.slab)+len(a.slab)))
	}

	a.slab = append(a.slab, *state)

	a.flags[flagKey] = &a.slab[len(a.slab)-1]
	if a.valid && state.Failed {
		a.valid = false
	}
}

// minSlab is the size of the first block of states of a value that was not told how many flags it holds.
const minSlab = 8

// allFlagsWire is the JSON of the flags: the states and whether they are valid.
type allFlagsWire struct {
	Flags flagStates `json:"flags,omitempty"`
	Valid bool       `json:"valid"`
}

// MarshalJSON is serializing the object to JSON, it will produce a JSON you can sent to your front-end.
func (a AllFlags) MarshalJSON() ([]byte, error) {
	res := allFlagsWire{
		Flags: a.sent(),
		Valid: a.IsValid(),
	}

	data, err := jsonkit.Marshal(res)
	if err != nil {
		return nil, fmt.Errorf("encoding the flags: %w", err)
	}

	return data, nil
}

// MarshalJSONTo is the streaming form of MarshalJSON, which the encoder of encoding/json calls in the Go versions that
// build it on encoding/json/v2: the flags are written to the response as they are encoded, with no buffer of the whole
// answer and no copy of it. The bytes are those of MarshalJSON.
func (a AllFlags) MarshalJSONTo(enc *jsontext.Encoder) error {
	res := allFlagsWire{
		Flags: a.sent(),
		Valid: a.IsValid(),
	}

	err := jsonv2.MarshalEncode(enc, &res)
	if err != nil {
		return fmt.Errorf("encoding the flags: %w", err)
	}

	return nil
}

// IsValid is a getter to know if the AllFlags object is valid.
func (a *AllFlags) IsValid() bool {
	return a.valid
}

// GetFlags returns the state of every flag by name. The states belong to this value: the caller may change them (the
// request's own copies), but not what their value and metadata maps share with the flags.
func (a *AllFlags) GetFlags() map[string]*FlagState {
	return a.flags
}

// sent is the flags as they are sent: the flags with the segment status of the unhealthy ones in their metadata. The
// metadata of a state is the map that its evaluation made, so the status is written into it (no copy, and nothing for
// a flag whose lookups were healthy). The state is changed in place: the same keys, no growth.
func (a AllFlags) sent() map[string]*FlagState {
	for _, state := range a.flags {
		if state.SegmentStatus.Reported() {
			state.Metadata = state.MetadataWithStatus()
		}
	}

	return a.flags
}
