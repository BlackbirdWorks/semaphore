package flagruntime

import (
	"cmp"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// ObjectStatus is the status of one source object.
type ObjectStatus struct {
	// Since is the time the object left the state ok, as this process saw it (the clock of the build that first
	// saw it not ok); zero for an object that is ok.
	Since time.Time `json:"since,omitzero"`
	// SinceAt is the elapsed-time mark of Since, for the age of the state; it is never published.
	SinceAt clock.Mark `json:"-"`
	// Name is the object name.
	Name string `json:"name"`
	// Kind is the object kind.
	Kind string `json:"kind"`
	// State is the state: ok, stale, missing, pending or invalid (undecodable, last good content kept).
	State ObjectState `json:"state"`
	// Checksum is the checksum of the content held (keyless for flagSets documents).
	Checksum string `json:"checksum"`
	// RawChecksum is the checksum of the exact held bytes for internal cache persistence only; never published.
	// Empty when identical to Checksum.
	RawChecksum string `json:"-"`
	// Reason says why the state is not ok.
	Reason string `json:"reason"`
	// Rejected lists the flags that failed validation.
	Rejected []FlagRejection `json:"rejected"`
	// Warnings lists the flags that are accepted but have a setting that does not do what it says (a window that ends
	// before it starts, a step without a date). They are listed once for each change of the object, never logged at
	// each reload.
	Warnings []FlagWarning `json:"warnings,omitempty"`
	// UnknownFieldPaths lists the first unknown field paths noticed when decoding this object (bounded).
	UnknownFieldPaths []string `json:"unknownFieldPaths,omitempty"`
	// Flags is the number of flags held (flag sets held, for a document).
	Flags int `json:"flags"`
	// EncodedBytes is the number of bytes of the stored variation value encodings that the object holds (not part of
	// the /info document: the metric semaphore_config_encoded_bytes reports the sum).
	EncodedBytes int `json:"-"`
	// UnknownFields counts the unknown fields noticed when decoding this object.
	UnknownFields int `json:"unknownFields,omitzero"`
}

// FlagRejection is one flag that failed validation.
type FlagRejection struct {
	// Flag is the flag key.
	Flag string `json:"flag"`
	// Reason says what is wrong.
	Reason string `json:"reason"`
	// Kept says that the flag keeps its previous definition.
	Kept bool `json:"kept"`
}

// FlagWarning is one flag that is accepted with a setting that has no effect the way it was meant.
type FlagWarning struct {
	// Flag is the flag key.
	Flag string `json:"flag"`
	// Reason says what is wrong. It names the setting and the dates of the window, never flag content.
	Reason string `json:"reason"`
}

// HeldChecksum returns the checksum of the exact held bytes, falling back to Checksum when RawChecksum is empty.
func (s *ObjectStatus) HeldChecksum() string { return cmp.Or(s.RawChecksum, s.Checksum) }
