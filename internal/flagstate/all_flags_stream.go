package flagstate

import (
	"encoding/json/jsontext"
	"fmt"
)

// AllFlagsWriter writes the all flags answer to an encoder as the states come, in ascending key order: the bytes are
// those of [AllFlags.MarshalJSONTo] for the same states, but no table of the states is built, no key list is sorted and
// no state is looked up by key. The caller adds the states in ascending key order, each flag once, and ends the answer
// with [AllFlagsWriter.End].
type AllFlagsWriter struct {
	enc  *jsontext.Encoder
	root ObjectWriter
	err  error
	// open says that the object of the flags is begun: an answer with no flag has no "flags" member.
	open bool
	// invalid says that a state of the answer failed.
	invalid bool
}

// NewAllFlagsWriter starts the answer on the encoder.
func NewAllFlagsWriter(enc *jsontext.Encoder) AllFlagsWriter {
	return AllFlagsWriter{enc: enc, root: NewObjectWriter(enc)}
}

// Add writes the state of a flag. The state is read, never kept; a state whose segment lookups were not healthy is
// written with the segment status in its metadata, a copy that leaves the map of the flag as it is.
func (w *AllFlagsWriter) Add(key string, state *FlagState) {
	if state.Failed {
		w.invalid = true
	}

	if w.err != nil {
		return
	}

	if !w.open {
		w.open = true
		w.root.Key("flags")
		w.err = w.root.err

		if w.err == nil {
			w.err = w.enc.WriteToken(jsontext.BeginObject)
		}

		if w.err != nil {
			w.err = fmt.Errorf("writing the flag states: %w", w.err)

			return
		}
	}

	err := w.enc.WriteToken(jsontext.String(key))
	if err != nil {
		w.err = fmt.Errorf("writing the flag states: %w", err)

		return
	}

	if state.SegmentStatus.Reported() {
		sent := *state
		sent.Metadata = state.MetadataWithStatus()
		state = &sent
	}

	w.err = encodeState(w.enc, key, state)
}

// Valid reports whether no state added so far failed.
func (w *AllFlagsWriter) Valid() bool { return !w.invalid }

// End writes the end of the flags and the validity, and returns the first error of the writes.
func (w *AllFlagsWriter) End() error {
	if w.err != nil {
		return w.err
	}

	if w.open {
		err := w.enc.WriteToken(jsontext.EndObject)
		if err != nil {
			return fmt.Errorf("writing the flag states: %w", err)
		}
	}

	w.root.Key("valid")
	w.root.Bool(!w.invalid)

	err := w.root.End()
	if err != nil {
		return fmt.Errorf("encoding the flags: %w", err)
	}

	return nil
}
