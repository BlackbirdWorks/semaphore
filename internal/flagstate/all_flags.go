package flagstate

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"slices"
	"strconv"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// AllFlags is a snapshot of the state of multiple feature flags with regard to a specific user.
// This is the return type of the AllFlagsState method of the client.
// Serializing this object to JSON MarshalJSON() will produce a JSON you can sent to your front-end.
//
//nolint:recvcheck // MarshalJSON uses a value receiver for json.Marshal when AllFlags is passed by value.
type AllFlags struct {
	// set is the state of the flags. It is behind one pointer so that a copy of the value is an alias of the same
	// object: the map and the slab always travel together, and a copy never owns half of them (two copies that add
	// flags would otherwise write into the same block of the slab).
	set *flagSet
}

// flagSet is what an AllFlags holds.
type flagSet struct {
	// flags is the state of every flag by name. The states are held by pointer, so that the encoder walks them in place
	// instead of copying each one to encode it. A state belongs to this value (the request's own, never shared).
	flags map[string]*FlagState

	// slab is the memory of the states: they are made in blocks, not one by one.
	slab []FlagState

	// valid if false it means there was an error (such as the data store not being available),
	// in which case no flag data is in this object.
	valid bool
}

// NewAllFlags will create a new AllFlags for a specific user.
// It sets valid to true, because until we have an error everything is valid.
func NewAllFlags() AllFlags { return NewAllFlagsSized(0) }

// NewAllFlagsSized is [NewAllFlags] for a caller that knows how many flags it adds: the table is made once, at that
// size, and does not grow flag by flag.
func NewAllFlagsSized(size int) AllFlags {
	return AllFlags{set: &flagSet{
		valid: true,
		flags: make(map[string]*FlagState, size),
		slab:  make([]FlagState, 0, size),
	}}
}

// AddFlag is adding a flag in the list for the specific user. The state is copied: the caller keeps its own. A copy of
// the AllFlags is the same set: a flag added through one is seen through the other.
func (a *AllFlags) AddFlag(flagKey string, state *FlagState) {
	set := a.set
	if len(set.slab) == cap(set.slab) {
		// a block that is full is left to the states that point into it, and a new one is made
		set.slab = make([]FlagState, 0, max(minSlab, len(set.slab)+len(set.slab)))
	}

	set.slab = append(set.slab, *state)

	set.flags[flagKey] = &set.slab[len(set.slab)-1]
	if set.valid && state.Failed {
		set.valid = false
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

const (
	allFlagsOuterOverhead = 24
	nilFlagStateOverhead  = 8
	flagStateBaseBytes    = 105
	errDetailsOverhead    = 18
	decimalBase           = 10
)

// MarshalWireLine encodes the all-flags response into a single newline-terminated JSON buffer matching [jsonkit.Wire],
// writing the sorted map entries directly into one pre-sized slice.
func (a AllFlags) MarshalWireLine() ([]byte, error) {
	flags := a.sent()
	valid := a.IsValid()

	if len(flags) == 0 {
		if valid {
			return []byte(`{"valid":true}` + "\n"), nil
		}

		return []byte(`{"valid":false}` + "\n"), nil
	}

	keys := make([]string, 0, len(flags))
	size := allFlagsOuterOverhead + len(flags)

	for key, state := range flags {
		keys = append(keys, key)
		size += estimateFlagStateBytes(key, state)
	}

	slices.Sort(keys)

	dst := make([]byte, 0, size)
	dst = append(dst, `{"flags":{`...)

	var err error

	for i, key := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}

		dst = jsonkit.AppendString(dst, key)
		dst = append(dst, ':')

		dst, err = appendFlagState(dst, key, flags[key])
		if err != nil {
			return nil, err
		}
	}

	dst = append(dst, `},"valid":`...)
	dst = strconv.AppendBool(dst, valid)

	return append(dst, "}\n"...), nil
}

func appendFlagState(dst []byte, key string, state *FlagState) ([]byte, error) {
	if state == nil {
		return append(dst, "null"...), nil
	}

	var err error

	dst = append(dst, `{"value":`...)

	if enc, ok := state.Value.(EncodedValue); ok {
		if !enc.Held() {
			return nil, fmt.Errorf("encoding the state of %q: %w", key, ErrNoEncoding)
		}

		dst = append(dst, enc.Raw()...)
	} else {
		dst, err = jsonkit.AppendValue(dst, state.Value)
		if err != nil {
			return nil, fmt.Errorf("encoding the state of %q: %w", key, err)
		}
	}

	dst = append(dst, `,"timestamp":`...)
	dst = strconv.AppendInt(dst, state.Timestamp, decimalBase)
	dst = append(dst, `,"variationType":`...)
	dst = jsonkit.AppendString(dst, state.VariationType)
	dst = append(dst, `,"trackEvents":`...)
	dst = strconv.AppendBool(dst, state.TrackEvents)
	dst = append(dst, `,"errorCode":`...)
	dst = jsonkit.AppendString(dst, state.ErrorCode)

	if state.ErrorDetails != "" {
		dst = append(dst, `,"errorDetails":`...)
		dst = jsonkit.AppendString(dst, state.ErrorDetails)
	}

	dst = append(dst, `,"reason":`...)
	dst = jsonkit.AppendString(dst, state.Reason)

	if len(state.Metadata) > 0 {
		dst = append(dst, `,"metadata":`...)

		dst, err = jsonkit.AppendMap(dst, state.Metadata)
		if err != nil {
			return nil, fmt.Errorf("encoding the state of %q: %w", key, err)
		}
	}

	return append(dst, '}'), nil
}

func estimateFlagStateBytes(key string, state *FlagState) int {
	if state == nil {
		return len(key) + nilFlagStateOverhead
	}

	size := flagStateBaseBytes + len(key) + len(state.VariationType) + len(state.ErrorCode) + len(state.Reason)

	if enc, ok := state.Value.(EncodedValue); ok {
		size += enc.Len()
	} else {
		size += jsonkit.EstimateValueBytes(state.Value)
	}

	if state.ErrorDetails != "" {
		size += errDetailsOverhead + len(state.ErrorDetails)
	}

	size += jsonkit.EstimateMapBytes(state.Metadata)

	return size
}

// IsValid is a getter to know if the AllFlags object is valid.
func (a *AllFlags) IsValid() bool {
	return a.set != nil && a.set.valid
}

// GetFlags returns the state of every flag by name. The states belong to this value: the caller may change them (the
// request's own copies), but not what their value and metadata maps share with the flags. The caller must not add or
// replace entries of the returned map: flags are added with [AllFlags.AddFlag].
func (a *AllFlags) GetFlags() map[string]*FlagState {
	if a.set == nil {
		return nil
	}

	return a.set.flags
}

// sent is the flags as they are sent: the flags with the segment status of the unhealthy ones in their metadata. The
// metadata of a state is the map that its evaluation made, so the status is written into it (no copy, and nothing for
// a flag whose lookups were healthy). The state is changed in place: the same keys, no growth.
func (a AllFlags) sent() map[string]*FlagState {
	flags := a.GetFlags()
	for _, state := range flags {
		if state.SegmentStatus.Reported() {
			state.Metadata = state.MetadataWithStatus()
		}
	}

	return flags
}
