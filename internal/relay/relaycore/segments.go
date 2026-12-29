package relaycore

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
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
	// AwaitedSnapshots is the number of snapshot segments that the readiness waits for: with in-process evaluation on,
	// the segments that a flag of a served flag set needs inlined, whose first pull is not complete or whose members
	// the flag set was not built with yet. It is zero when in-process evaluation is off, once the start deadline
	// passed, and for a segment whose connection failed its first dial. It is not part of the JSON.
	AwaitedSnapshots int `json:"-"`
}

// SegmentSetHealth is the number of served dynamic segments of a flag set that are healthy and that have a store
// error.
type SegmentSetHealth struct {
	// Lookups is the state of each lookup segment of the set: its cache as it runs, its version and its breaker.
	Lookups map[string]SegmentLookupState `json:"lookups,omitempty"`
	// Snapshots is the state of each snapshot segment of the set: where its version comes from and, for a segment that
	// follows the metadata of the segment writer, what the relay saw of it.
	Snapshots  map[string]segmentruntime.SnapshotStatus `json:"snapshots,omitempty"`
	Healthy    int                                      `json:"healthy"`
	StoreError int                                      `json:"storeError"`
}

// SegmentLookupState is the live state of the object of one lookup segment (its cache, version and breaker).
type SegmentLookupState struct {
	// HeldAt is when the held set was read, in UTC.
	HeldAt time.Time `json:"heldAt,omitzero"`
	// VersionHash is a short hash of the version that cached answers must match (the value of the version key is the
	// operator's data and is not shown); it changes when the version does, and is empty when none was learned.
	VersionHash string `json:"versionHash,omitempty"`
	// VersionSource is where the version comes from: "key" is the version key of the definition, "sdk" the metadata of
	// the segment writer; empty when the segment has none (its cached answers expire by their time-to-live).
	VersionSource segmentruntime.VersionSource `json:"versionSource,omitempty"`
	// Breaker is the state of the breaker: closed, open or half-open.
	Breaker string `json:"breaker"`
	// SDK is the metadata of the segment writer as the relay last read it.
	SDK segmentruntime.SDKMetaStatus `json:"sdk,omitzero"`
	// Entries is the number of cached answers.
	Entries int `json:"entries"`
	// MaxEntries and Shards are the settings of the cache as it runs.
	MaxEntries int `json:"maxEntries"`
	Shards     int `json:"shards"`
	// Failures is the number of consecutive failed calls counted by a closed breaker.
	Failures int `json:"failures"`
	// HeldMembers is the number of members of the held set.
	HeldMembers int `json:"heldMembers,omitempty"`
	// CacheOff is true for a segment without a cache.
	CacheOff bool `json:"cacheOff,omitempty"`
	// Held is true while the segment holds its whole set in memory and answers every lookup from it, with no call to
	// the store.
	Held bool `json:"held,omitempty"`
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

	out.AwaitedSnapshots = c.awaitedSnapshots(served, out.Stores)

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
			Snapshots:  set.Segments.View.SnapshotStatus(),
		}
	}

	return out
}

// awaitedSnapshots counts the snapshot segments of the served flag sets that in-process clients wait for (see
// [SegmentsStatus.AwaitedSnapshots]).
func (c *Core) awaitedSnapshots(served *flagruntime.Runtime, stores []segmentstore.ConnectionState) int {
	//nolint:forbidigo // compares against runtime-clock startDeadline
	if !c.inProcess || !time.Now().Before(c.startDeadline) {
		return 0
	}

	var total int

	for _, conn := range rawAwaited(served) {
		// a connection whose first dial failed is not waited for: a connection that says startup: wait fails the start
		// by itself, and the others serve the flag from the relay until the snapshot arrives
		i := slices.IndexFunc(stores, func(s segmentstore.ConnectionState) bool { return s.Name == conn })
		if i < 0 || stores[i].State == "error" || stores[i].State == "closed" {
			continue
		}

		total++
	}

	return total
}

// rawAwaited is the connection of each snapshot segment that a served flag set waits for, one entry for each segment
// of each flag set.
func rawAwaited(served *flagruntime.Runtime) []string {
	var out []string

	for _, set := range served.FlagSets {
		out = append(out, set.AwaitedSnapshots()...)
	}

	return out
}

// lookupStates is the state of the lookup segments of a view, nil when it has none.
func lookupStates(view *segmentruntime.View) map[string]SegmentLookupState {
	var out map[string]SegmentLookupState

	sources := view.LookupVersionSources()
	sdkMetas := view.LookupSDKMeta()

	statuses := view.LookupStatus()
	for name := range statuses {
		status := statuses[name]

		if out == nil {
			out = map[string]SegmentLookupState{}
		}

		out[name] = SegmentLookupState{
			VersionHash: versionHash(
				status.Version,
			),
			VersionSource: sources[name],
			SDK:           sdkMetas[name],
			Breaker:       status.Breaker.String(),
			Entries:       status.Entries,
			MaxEntries:    status.MaxEntries,
			Shards:        status.Shards,
			Failures:      status.Failures,
			CacheOff:      status.CacheOff,
			Held:          status.Held,
			HeldMembers:   status.HeldMembers,
			HeldAt:        status.HeldAt,
		}
	}

	return out
}

// versionHash is the first 8 bytes of the SHA-256 of a version, in hex, empty for no version.
func versionHash(version string) string {
	if version == "" {
		return ""
	}

	sum := sha256.Sum256([]byte(version))

	return hex.EncodeToString(sum[:8])
}
