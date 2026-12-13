package relaycore

import (
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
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
	Files []model.IncrementalFileInfo `json:"files"`
}

// incrementalStatus reads the stores that read only what changed, in connection name order.
func (c *Core) incrementalStatus() []IncrementalStatus {
	out := make([]IncrementalStatus, 0, len(c.incremental))

	for _, name := range slices.Sorted(maps.Keys(c.incremental)) {
		out = append(out, IncrementalStatus{Connection: name, Files: incrementalFiles(c.incremental[name].Stats())})
	}

	return out
}

// incrementalFiles maps the stats of the sets of a store to what /info shows: no content and no key.
func incrementalFiles(all []deltaset.KeyStats) []model.IncrementalFileInfo {
	files := make([]model.IncrementalFileInfo, 0, len(all))

	for i := range all {
		stats := all[i].Stats
		files = append(files, model.IncrementalFileInfo{
			File:               all[i].Key,
			LastFullReason:     stats.LastFullReason.String(),
			FullReads:          stats.FullPasses,
			DeltaReads:         stats.DeltaPasses,
			FullRereads:        stats.FullRereads,
			ItemsApplied:       stats.ItemsApplied,
			TombstonesApplied:  stats.TombstonesApplied,
			TombstonesHeld:     stats.HeldTombstones,
			ItemsWithoutUpdate: stats.ItemsWithoutUpdate,
			FutureItems:        stats.FutureItems,
			UnreadableItems:    stats.UnreadableItems,
			StaleFullReads:     stats.StaleFullReads,
			Lagging:            stats.Lagging,
			StoreClockSupplied: stats.StoreNowSupplied,
			DeltaUnavailable:   stats.DeltaUnavailable,
			Unreconciled:       stats.Unreconciled,
			CountOffset:        stats.CountOffset,
			Reason:             string(all[i].Cause),
		})
	}

	return files
}
