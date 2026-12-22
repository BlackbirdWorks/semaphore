package cachestate

import (
	"context"
	"errors"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// Defaults of the cache directory.
const (
	// DefaultMaxSnapshotBytes bounds the state of a cache directory: the encoded snapshot.
	DefaultMaxSnapshotBytes = 16 << 20
	// DefaultMaxObjectBytes bounds one object download.
	DefaultMaxObjectBytes = 16 << 20
	// DefaultMaxTotalBytes bounds the sum of the sizes of the distinct objects of a generation.
	DefaultMaxTotalBytes = 1 << 30
)

// ErrNothingRestored is what [Hooks.Restore] returns when there is no saved state: not a failure.
var ErrNothingRestored = errors.New("objectstore: nothing to restore")

// Restored is persisted state handed back at start (see [Hooks.Restore]).
type Restored struct {
	// ETag and Snapshot are the last accepted generation as it was saved: Snapshot is its encoded document.
	ETag     string
	Snapshot []byte
	// Objects are the saved verified objects. The reader hashes them: a corrupted one is simply not found by
	// its checksum and fetched again.
	Objects [][]byte
	// Stale lists the names that were served from earlier content when the state was saved: the reader gives
	// each of them that content (found in Objects by its checksum) as its last good one, so after the restart the
	// name is stale with the same bytes, not missing.
	Stale []StaleObject
}

// StaleObject is the entry a name was served from when it was stale: the content is in [Restored.Objects].
type StaleObject struct {
	Name     string
	Kind     string
	Format   string
	Checksum flagspec.Checksum
}

// Persist is what a [Hooks.Save] call gets after a snapshot was published. Every field is read-only and
// shared with the reader: a hook must copy what it keeps.
type Persist struct {
	// State is the snapshot that was published.
	State *Snapshot
	// ETag and Snapshot are the ACCEPTED generation (the one State comes from), never a rejected one that was read
	// later: Snapshot is its encoded document.
	ETag     string
	Snapshot []byte
}

// Hooks are the seams the cache directory (package statedir) plugs into. Every field is optional. A hook must not
// block. The arguments of Save are read-only: do not change them and do not keep them without copying.
type Hooks struct {
	// Restore is called once when the relay starts. It returns [ErrNothingRestored] when nothing was saved.
	Restore func(ctx context.Context) (*Restored, error)
	// Save is called after every published snapshot. It must return quickly: a cache directory queues the write.
	Save func(Persist)
	// Retry re-queues the last failed save, if any, on the next poll pass. It is a no-op when the last save
	// succeeded or a write is already queued or running. It must not block.
	Retry func()
	// StateStatus is called every time the status is made and returns the state of the persistence behind Save and
	// Restore. It must not block.
	StateStatus func() StateStatus
}
