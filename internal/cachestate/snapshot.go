package cachestate

import (
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// State is the state of one object name in a [Snapshot]. The set is closed.
type State string

const (
	// StateOK means the bytes are the verified content of the checksum the manifest of this generation lists.
	StateOK State = "ok"
	// StateStale means the fetch or the verification of the listed content failed, and an earlier verified
	// content of the same name exists: the snapshot carries those bytes and their own checksum.
	StateStale State = "stale"
	// StateMissing means the fetch or the verification failed and no content of the name was ever loaded.
	StateMissing State = "missing"
)

// ReasonNotRestored is the reason of an object that the restored state did not have: it is fetched after the first poll
// of the live source.
const ReasonNotRestored = "not-restored"

// ObjectState is what a snapshot says about one object name.
type ObjectState struct {
	// Kind and Format are those of the entry that Bytes belong to ("flags" or "flagSets", "json", "yaml", "toml").
	Kind   string
	Format string
	// Checksum is the checksum of Bytes. For a missing or pending object it is the listed checksum.
	Checksum controlplane.Checksum
	// State and Reason: Reason is empty for an ok object, and for the others the closed code of the failure
	// (the Reason* constants).
	State  State
	Reason string
	// Bytes is the verified content, nil for a missing or pending object. It is shared with other names of the
	// same checksum and with later snapshots: never change it.
	Bytes []byte
	// Origin is a hash of the connection and the key an ok object is read from, see flagruntime.OriginOf; zero for
	// the others.
	// A name can change with the content (a source that names its objects by checksum); the origin stays the same.
	Origin uint64
}

// Snapshot is the immutable result of one generation of the manifest. A later snapshot of the same
// generation carries a state change of an object (a retried object that succeeded or failed again).
type Snapshot struct {
	// CreatedAt is the createdAt of the manifest, the same on every replica that reads it; zero when the manifest has
	// none.
	CreatedAt time.Time
	// Objects maps the name of every object of the manifest to its state. Never change it.
	Objects map[string]ObjectState
	// Channel is the channel of the manifest.
	Channel string
	// Generation is the generation of the manifest.
	Generation uint64
	// Revision is the sequence number of the snapshot: the reader numbers every snapshot it emits, from 1, so a second
	// snapshot at the same generation (an object that recovered) has a revision of its own.
	Revision uint64
}

// Names returns the object names in sorted order.
func (s *Snapshot) Names() []string {
	names := make([]string, 0, len(s.Objects))
	for name := range s.Objects {
		names = append(names, name)
	}

	slices.Sort(names)

	return names
}
