package relaycore

import (
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// SegmentsStatus is the state of the dynamic segments of the process.
type SegmentsStatus struct {
	// Sets is the live health of the served dynamic segments of each flag set that has some.
	Sets map[string]SegmentSetHealth `json:"sets,omitempty"`
	// Stores is the state of each connection that can serve segments.
	Stores []segmentstore.ConnectionState `json:"stores,omitempty"`
	// Bindings is the number of shared bindings that the served runtime uses (one for each segments object, connection
	// and reading of a missing key), and the state of the held sets of each connection.
	Bindings segmentruntime.BindingsStatus `json:"bindings"`
	// Resolver sums what the resolvers of every generation did since the start.
	Resolver resolver.Stats `json:"resolver"`
}

// SegmentSetHealth is the number of served dynamic segments of a flag set that are healthy and that have a store
// error.
type SegmentSetHealth struct {
	// Lookups is the state of each lookup segment of the set: its cache as it runs, its version and its breaker.
	Lookups    map[string]SegmentLookupState `json:"lookups,omitempty"`
	Healthy    int                           `json:"healthy"`
	StoreError int                           `json:"storeError"`
}

// SegmentLookupState is the live state of the object of one lookup segment (its cache, version and breaker).
type SegmentLookupState struct {
	// Version is the version that cached answers must match, empty when none was learned.
	Version string `json:"version,omitempty"`
	// Breaker is the state of the breaker: closed, open or half-open.
	Breaker string `json:"breaker"`
	// Entries is the number of cached answers.
	Entries int `json:"entries"`
	// MaxEntries and Shards are the settings of the cache as it runs.
	MaxEntries int `json:"maxEntries"`
	Shards     int `json:"shards"`
	// Failures is the number of consecutive failed calls counted by a closed breaker.
	Failures int `json:"failures"`
	// CacheOff is true for a segment without a cache.
	CacheOff bool `json:"cacheOff,omitempty"`
}

// segmentsStatus reads the live state: the connections, the views of the runtime that is served and the counters.
// It evaluates nothing and calls no store.
func (c *Core) segmentsStatus() SegmentsStatus {
	served := c.holder.Load()
	out := SegmentsStatus{Stores: c.segs.States(), Resolver: c.segObs.Stats(), Bindings: served.SegmentBindings()}

	// the readiness waits for the connections that the served generation uses: a connection that an earlier
	// generation bound, and this one dropped, has its state shown and is not waited for
	used := served.SegmentConnections()
	for i := range out.Stores {
		if !slices.Contains(used, out.Stores[i].Name) {
			out.Stores[i].FirstDialPending = false
		}
	}

	for name, set := range served.FlagSets {
		if set.Segments == nil || set.Segments.View == nil {
			continue
		}

		if out.Sets == nil {
			out.Sets = map[string]SegmentSetHealth{}
		}

		healthy, failing := set.Segments.View.Health()
		out.Sets[name] = SegmentSetHealth{
			Healthy:    healthy,
			StoreError: failing,
			Lookups:    lookupStates(set.Segments.View),
		}
	}

	return out
}

// lookupStates is the state of the lookup segments of a view, nil when it has none.
func lookupStates(view *segmentruntime.View) map[string]SegmentLookupState {
	var out map[string]SegmentLookupState

	for name, status := range view.LookupStatus() {
		if out == nil {
			out = map[string]SegmentLookupState{}
		}

		out[name] = SegmentLookupState{
			Version: status.Version, Breaker: status.Breaker.String(), Entries: status.Entries,
			MaxEntries: status.MaxEntries, Shards: status.Shards, Failures: status.Failures, CacheOff: status.CacheOff,
		}
	}

	return out
}
