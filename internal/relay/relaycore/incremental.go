package relaycore

import (
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// incrementalStore is a store that reads only what changed: it tells the state of each file it holds, and drops the
// state of the files that left the configuration.
type incrementalStore interface {
	Stats() []deltaset.KeyStats
	// Retain keeps the state of the files of these keys only.
	Retain(keys []string)
}

// IncrementalStatus is the state of the files of one connection whose store reads only what changed.
type IncrementalStatus struct {
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// Files are the files read so far, sorted by name.
	Files []deltaset.KeyStats `json:"files"`
}

// incrementalStatus reads the stores that read only what changed, in connection name order.
func (c *Core) incrementalStatus() []IncrementalStatus {
	out := make([]IncrementalStatus, 0, len(c.incremental))

	for _, name := range slices.Sorted(maps.Keys(c.incremental)) {
		out = append(out, IncrementalStatus{Connection: name, Files: c.incremental[name].Stats()})
	}

	return out
}
