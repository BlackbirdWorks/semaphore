package manifestreader

import (
	"errors"
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// Defaults of the stores and of the cache directory.
const (
	// DefaultRequestTimeout bounds every request of a store.
	DefaultRequestTimeout = 60 * time.Second
	// DefaultMaxManifestBytes bounds the state of a cache directory: its manifest.
	DefaultMaxManifestBytes = 16 << 20
	// DefaultMaxObjectBytes bounds one object download.
	DefaultMaxObjectBytes = 16 << 20
	// DefaultMaxTotalBytes bounds the sum of the sizes of the distinct objects of a generation.
	DefaultMaxTotalBytes = 1 << 30
)

// ErrNothingRestored is what [Hooks.Restore] returns when there is no saved state: not a failure.
var ErrNothingRestored = errors.New("manifestreader: nothing to restore")

// ErrInvalidConfig is matched by the error of a store that is built from a configuration it cannot use.
var ErrInvalidConfig = errors.New("manifestreader: invalid config")

// ValidKey reports whether key can be an absolute bucket key: not empty and not starting with a slash.
func ValidKey(key string) bool {
	return key != "" && key[0] != '/'
}

// Restored is persisted state handed back at start (see [Hooks.Restore]).
type Restored struct {
	// ETag and Manifest are the last accepted manifest as it was saved.
	ETag     string
	Manifest []byte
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
	Checksum controlplane.Checksum
}

// Persist is what a [Hooks.Save] call gets after a snapshot was published. Every field is read-only and
// shared with the reader: a hook must copy what it keeps.
type Persist struct {
	Snapshot *Snapshot
	// ETag and Manifest are the ACCEPTED manifest (the one the snapshot comes from), never a rejected one that
	// was read later.
	ETag     string
	Manifest []byte
}

// Hooks are the seams the cache directory (package statedir) plugs into. Every field is optional. A hook must not
// block. The arguments of Save are read-only: do not change them and do not keep them without copying.
type Hooks struct {
	// Restore is called once when the relay starts. It returns [ErrNothingRestored] when nothing was saved.
	Restore func() (*Restored, error)
	// Save is called after every published snapshot. It must return quickly: a cache directory queues the write.
	Save func(Persist)
	// StateStatus is called every time the status is made and returns the state of the persistence behind Save and
	// Restore. It must not block.
	StateStatus func() StateStatus
}

