package statewriter_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore/internal/statewriter"
)

const (
	objFlags = "flags-a"
	objSets  = "sets"
	// guard is the number of snapshots that wait before the writer forgets the oldest.
	guard = 64
)

// step is one thing that happens to the writer: the reader offers a snapshot, or the engine decides a round.
type step struct {
	offer   *cachestate.Persist
	result  *flagruntime.RoundResult
	objects map[string]*flagruntime.ObjectStatus
}

// written is what one write handed to the store: the revision, the snapshot and, per object, the state and the
// content.
type written struct {
	flags, sets   string
	snapshot      string
	flagsChecksum string
	flagsState    cachestate.State
	revision      uint64
}

// objectOf is the content of an object: its bytes are its own checksum, so a test reads which content it holds.
func objectOf(kind, content string) *cachestate.ObjectState {
	return &cachestate.ObjectState{
		Kind: kind, Format: "yaml", State: cachestate.StateOK, Bytes: []byte(content),
		Checksum: flagspec.Checksum{Algorithm: "sha256", Value: content},
	}
}

// staleOf is an object that the reader serves from earlier content of its own.
func staleOf(kind, content string) *cachestate.ObjectState {
	state := objectOf(kind, content)
	state.State, state.Reason = cachestate.StateStale, "download"

	return state
}

func snapshotWith(revision uint64, flags, sets *cachestate.ObjectState) cachestate.Persist {
	return cachestate.Persist{
		ETag: "etag", Snapshot: []byte("snapshot"),
		State: &cachestate.Snapshot{
			Revision: revision, Generation: revision,
			Objects: map[string]cachestate.ObjectState{objFlags: *flags, objSets: *sets},
		},
	}
}

func snapshotOf(revision uint64, flags, sets string) cachestate.Persist {
	return snapshotWith(revision, objectOf(flagspec.KindFlags, flags), objectOf(flagspec.KindFlagSets, sets))
}

// round is a decided round: Applied with content, or not.
func round(revision uint64, outcome flagruntime.Outcome, content bool) *flagruntime.RoundResult {
	return &flagruntime.RoundResult{
		Outcome: outcome, Code: string(outcome),
		Revision: revision, ContentApplied: content,
	}
}

// held is what the runtime holds: the checksum per object, and its state.
func held(flags, sets string, flagsState flagruntime.ObjectState) map[string]*flagruntime.ObjectStatus {
	return map[string]*flagruntime.ObjectStatus{
		objFlags: {Name: objFlags, Kind: flagspec.KindFlags, State: flagsState, Checksum: flags},
		objSets:  {Name: objSets, Kind: flagspec.KindFlagSets, State: flagruntime.ObjectOK, Checksum: sets},
	}
}

func never() uint64 { return 0 }

func writtenOf(persist *cachestate.Persist) written {
	return written{
		revision: persist.State.Revision, flags: string(persist.State.Objects[objFlags].Bytes),
		sets: string(persist.State.Objects[objSets].Bytes), flagsState: persist.State.Objects[objFlags].State,
		snapshot: string(persist.Snapshot), flagsChecksum: persist.State.Objects[objFlags].Checksum.Value,
	}
}

// servedOK is the write of a revision whose flags the runtime holds as listed.
func servedOK(revision uint64, flags string) written {
	return written{
		revision: revision, flags: flags, sets: "s1", snapshot: "snapshot", flagsChecksum: flags,
		flagsState: cachestate.StateOK,
	}
}

// servedStale is the write of a revision whose flags the runtime holds from earlier content.
func servedStale(revision uint64, snapshot, flags, sets string) written {
	return written{
		revision: revision, flags: flags, sets: sets, snapshot: snapshot, flagsChecksum: flags,
		flagsState: cachestate.StateStale,
	}
}

func flagsBytesOf(persist *cachestate.Persist) string {
	return string(persist.State.Objects[objFlags].Bytes)
}

// The cache directory is handed what the runtime serves, once the engine stored the content, whichever of the offer
// of the snapshot and the decision of the round comes first. What is written names the checksum the runtime holds, with
// the snapshot of the generation it runs, and the snapshot of the reader is not changed.
func TestWriter_Decided(t *testing.T) {
	t.Parallel()

	one, two, three := snapshotOf(1, "f1", "s1"), snapshotOf(2, "f2", "s1"), snapshotOf(3, "f3", "s1")
	// the generation 3 could not download its flags object: the reader serves the bytes of the rejected generation 2
	downloadFailed := snapshotWith(3, staleOf(flagspec.KindFlags, "f2"), objectOf(flagspec.KindFlagSets, "s1"))
	downloadFailed.Snapshot = []byte("snapshot 3")
	okState, stale, invalid := flagruntime.ObjectOK, flagruntime.ObjectStale, flagruntime.ObjectInvalid

	tests := []struct {
		name        string
		steps       []step
		wantWritten []written
		wantWaiting int
	}{
		{
			name: "an applied revision is written",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)},
			},
			wantWritten: []written{servedOK(1, "f1")},
		},
		{
			name: "the decision before the offer: the write is made when the snapshot comes",
			steps: []step{
				{result: round(1, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)},
				{offer: &one},
			},
			wantWritten: []written{servedOK(1, "f1")},
		},
		{
			name: "a rejected revision is not written, and the next applied one is",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)},
				{offer: &two},
				{result: round(2, flagruntime.OutcomeRejected, false), objects: held("f1", "s1", okState)},
				{offer: &three},
				{result: round(3, flagruntime.OutcomeApplied, true), objects: held("f3", "s1", okState)},
			},
			wantWritten: []written{servedOK(1, "f1"), servedOK(3, "f3")},
		},
		{
			name: "a rejected first revision writes nothing",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeRejected, false), objects: held("", "", okState)},
			},
		},
		{
			name: "a bootstrap change that came with rejected content writes nothing of the content",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)},
				{offer: &two},
				{result: round(2, flagruntime.OutcomeApplied, false), objects: held("f1", "s1", okState)},
			},
			wantWritten: []written{servedOK(1, "f1")},
		},
		{
			name: "an ignored revision writes nothing",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeIgnored, false), objects: held("f1", "s1", okState)},
			},
		},
		{
			name: "a round without content writes nothing",
			steps: []step{
				{offer: &one},
				{result: round(0, flagruntime.OutcomeApplied, false), objects: held("f1", "s1", okState)},
			},
			wantWaiting: 1,
		},
		{
			name: "the engine keeps the latest: the revisions it dropped are not written",
			steps: []step{
				{offer: &one},
				{offer: &two},
				{offer: &three},
				{result: round(3, flagruntime.OutcomeApplied, true), objects: held("f3", "s1", okState)},
			},
			wantWritten: []written{servedOK(3, "f3")},
		},
		{
			name:        "a revision that the engine never decided is not written (a crash before the decision)",
			steps:       []step{{offer: &one}, {offer: &two}},
			wantWaiting: 2,
		},
		{
			name:  "a revision that was never offered writes nothing",
			steps: []step{{result: round(9, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)}},
		},
		{
			name: "after a rejected generation, a failed download writes the bytes the runtime holds, not the reader's",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)},
				{offer: &two},
				{result: round(2, flagruntime.OutcomeRejected, false), objects: held("f1", "s1", okState)},
				{offer: &downloadFailed},
				{result: round(3, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", stale)},
			},
			wantWritten: []written{servedOK(1, "f1"), servedStale(3, "snapshot 3", "f1", "s1")},
		},
		{
			name: "an object the engine could not decode is written with the content the runtime holds",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)},
				{offer: &two},
				{result: round(2, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", invalid)},
			},
			wantWritten: []written{servedOK(1, "f1"), servedStale(2, "snapshot", "f1", "s1")},
		},
		{
			name: "an object the runtime never held is written as missing",
			steps: []step{
				{offer: &one}, {result: round(1, flagruntime.OutcomeApplied, true), objects: held("", "s1", invalid)},
			},
			wantWritten: []written{{
				revision: 1, flags: "", sets: "s1", snapshot: "snapshot", flagsChecksum: "f1",
				flagsState: cachestate.StateMissing,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var saved []written

			writer := statewriter.New(func(p cachestate.Persist) { saved = append(saved, writtenOf(&p)) }, never)

			offered := map[*cachestate.Persist]string{}

			for _, one := range tt.steps {
				if one.offer != nil {
					offered[one.offer] = flagsBytesOf(one.offer)
					writer.Offer(*one.offer)
				}

				if one.result != nil {
					writer.Decided(one.result, one.objects)
				}
			}

			assert.Equal(t, nilIfEmpty(tt.wantWritten), nilIfEmpty(saved))
			assert.Equal(t, tt.wantWaiting, writer.Stats().Waiting)

			for persist, flags := range offered {
				assert.Equal(t, flags, flagsBytesOf(persist), "the snapshot of the reader is not changed")
			}
		})
	}
}

func nilIfEmpty[T any](in []T) []T {
	if len(in) == 0 {
		return nil
	}

	return in
}

// The engine decides the revision it took, never an older one: the snapshots older than the one taken are forgotten as
// they are offered, the one in flight and the newer ones are kept until they are decided, whatever their number. The
// revisions that were kept are the ones that a later decision writes.
func TestWriter_Offer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		offered     []uint64
		wantSaved   []uint64
		wantWaiting int
		taken       uint64
		decide      uint64
	}{
		{
			name: "older than the taken one are forgotten", taken: 3, offered: seq(1, 3),
			decide: 3, wantSaved: []uint64{3},
		},
		{
			name: "the one in flight survives newer offers", taken: 2, offered: seq(1, 4),
			decide: 2, wantWaiting: 2, wantSaved: []uint64{2, 3, 4},
		},
		{
			name: "a long run of newer offers does not drop the one in flight", taken: 1,
			offered: seq(1, guard), decide: 1, wantWaiting: guard - 1, wantSaved: seq(1, guard),
		},
		{
			name: "the guard of a stalled engine forgets the oldest", taken: 0,
			offered: seq(1, guard+6), decide: 1, wantWaiting: guard, wantSaved: seq(7, guard+6),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var saved []uint64

			writer := statewriter.New(
				func(p cachestate.Persist) { saved = append(saved, p.State.Revision) },
				func() uint64 { return tt.taken },
			)

			for _, revision := range tt.offered {
				writer.Offer(snapshotOf(revision, "f", "s"))
			}

			writer.Decided(round(tt.decide, flagruntime.OutcomeApplied, true), held("f", "s", flagruntime.ObjectOK))

			assert.Equal(t, tt.wantWaiting, writer.Stats().Waiting)

			// what is still waiting is what a later decision writes: the revisions are decided in order
			for _, revision := range tt.offered {
				writer.Decided(round(revision, flagruntime.OutcomeApplied, true), held("f", "s", flagruntime.ObjectOK))
			}

			assert.Equal(t, tt.wantSaved, saved)
		})
	}
}

func seq(from, to uint64) []uint64 {
	out := make([]uint64, 0, to-from+1)
	for revision := from; revision <= to; revision++ {
		out = append(out, revision)
	}

	return out
}

// ownObjects is the snapshot written and the status of the runtime for its objects. When the runtime holds earlier
// content of the objects (held), it is found in a waiting snapshot only.
func ownObjects(own int, held bool) (map[string]cachestate.ObjectState, map[string]*flagruntime.ObjectStatus) {
	objects := make(map[string]cachestate.ObjectState, own)
	status := make(map[string]*flagruntime.ObjectStatus, own)

	for i := range own {
		name := fmt.Sprintf("obj-%d", i)
		objects[name] = *objectOf(flagspec.KindFlags, fmt.Sprintf("listed-%d", i))
		status[name] = &flagruntime.ObjectStatus{
			Name: name, Kind: flagspec.KindFlags, State: flagruntime.ObjectOK,
			Checksum: fmt.Sprintf("listed-%d", i),
		}

		if held {
			status[name].State, status[name].Checksum = flagruntime.ObjectStale, fmt.Sprintf("held-%d", i)
		}
	}

	return objects, status
}

// waitingSnapshot is a snapshot that waits, of a revision higher than the one written. The first one holds the
// content of the runtime for the objects that have one.
func waitingSnapshot(index, size, own int) *cachestate.Snapshot {
	other := make(map[string]cachestate.ObjectState, size)

	for i := range size {
		sum := fmt.Sprintf("filler-%d-%d", index, i)
		if index == 0 && i < own {
			sum = fmt.Sprintf("held-%d", i)
		}

		other[fmt.Sprintf("o-%d-%d", index, i)] = *objectOf(flagspec.KindFlags, sum)
	}

	return &cachestate.Snapshot{Revision: uint64(index + 10), Objects: other}
}

// staleWithBytes counts the stale objects that carry their content.
func staleWithBytes(objects map[string]cachestate.ObjectState) int {
	stale := 0

	for name := range objects {
		if objects[name].State == cachestate.StateStale && len(objects[name].Bytes) > 0 {
			stale++
		}
	}

	return stale
}

// The work of a write grows with the objects of the snapshot, not with their square: every object is a lookup in an
// index made once. The checksums that the runtime holds can be in the snapshots that wait: they are indexed once per
// write (one pass over each waiting snapshot, on the first miss), however many objects look into them, and only when
// the snapshot being written and the last written content do not have them.
func TestWriter_Stats(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// waiting is the sizes of the snapshots that wait, each holding the content the runtime holds
		waiting []int
		// own is the number of objects of the snapshot written, whose runtime content is in the waiting snapshots
		own            int
		wantIndexed    uint64
		wantStaleBytes int
		wantWaiting    int
	}{
		{name: "50 objects", own: 50, wantIndexed: 50},
		{name: "500 objects", own: 500, wantIndexed: 500},
		{name: "5000 objects", own: 5000, wantIndexed: 5000},
		{name: "no waiting snapshot is read when nothing misses", own: 4, wantIndexed: 4},
		{
			name: "one waiting snapshot is indexed once", waiting: []int{6}, own: 4, wantIndexed: 4 + 6,
			wantStaleBytes: 4, wantWaiting: 1,
		},
		{
			name: "two waiting snapshots are indexed once each", waiting: []int{5, 3}, own: 4,
			wantIndexed: 4 + 5 + 3, wantStaleBytes: 4, wantWaiting: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var saved []cachestate.Persist

			writer := statewriter.New(func(p cachestate.Persist) { saved = append(saved, p) }, never)
			objects, status := ownObjects(tt.own, len(tt.waiting) > 0)

			// the waiting snapshots have a higher revision than the one written: the decision keeps them
			for index, size := range tt.waiting {
				writer.Offer(cachestate.Persist{State: waitingSnapshot(index, size, tt.own)})
			}

			writer.Offer(cachestate.Persist{State: &cachestate.Snapshot{Revision: 1, Objects: objects}})
			writer.Decided(round(1, flagruntime.OutcomeApplied, true), status)

			require.Len(t, saved, 1)

			stale := staleWithBytes(saved[0].State.Objects)

			assert.Equal(t, statewriter.Stats{Waiting: tt.wantWaiting, Indexed: tt.wantIndexed}, writer.Stats())
			assert.Equal(t, tt.wantStaleBytes, stale, "the held content is found in the waiting snapshot")
		})
	}
}

func TestWriter_MatchesRawChecksum(t *testing.T) {
	t.Parallel()

	const (
		rawSum     = "raw-flagset-sum"
		publicSum  = "public-flagset-sum"
		listedName = "s-set"
	)

	var saved []cachestate.Persist

	writer := statewriter.New(func(p cachestate.Persist) { saved = append(saved, p) }, never)
	objects := map[string]cachestate.ObjectState{
		listedName: *objectOf(flagspec.KindFlagSets, rawSum),
	}
	status := map[string]*flagruntime.ObjectStatus{
		listedName: {
			Name: listedName, Kind: flagspec.KindFlagSets, State: flagruntime.ObjectOK,
			Checksum: publicSum, RawChecksum: rawSum,
		},
	}

	writer.Offer(cachestate.Persist{State: &cachestate.Snapshot{Revision: 1, Objects: objects}})
	writer.Decided(round(1, flagruntime.OutcomeApplied, true), status)

	require.Len(t, saved, 1)
	got, ok := saved[0].State.Objects[listedName]
	require.True(t, ok)
	assert.Equal(t, cachestate.StateOK, got.State)
	assert.Equal(t, rawSum, got.Checksum.Value)
	assert.Equal(t, objects[listedName].Bytes, got.Bytes)
}

func TestWriter_ServedObjectStatusEdgeCases(t *testing.T) {
	t.Parallel()

	const (
		rawSum     = "raw-flagset-sum"
		otherSum   = "other-flagset-sum"
		listedName = "s-set"
	)

	tests := []struct {
		status    map[string]*flagruntime.ObjectStatus
		name      string
		wantState cachestate.State
		wantBytes bool
	}{
		{
			name:      "missing status leaves object without bytes",
			status:    map[string]*flagruntime.ObjectStatus{},
			wantState: cachestate.StateMissing,
		},
		{
			name: "empty held checksum leaves object without bytes",
			status: map[string]*flagruntime.ObjectStatus{
				listedName: {Name: listedName, Kind: flagspec.KindFlagSets, State: flagruntime.ObjectOK},
			},
			wantState: cachestate.StateMissing,
		},
		{
			name: "unknown held checksum leaves object without bytes",
			status: map[string]*flagruntime.ObjectStatus{
				listedName: {
					Name: listedName, Kind: flagspec.KindFlagSets, State: flagruntime.ObjectOK,
					RawChecksum: "missing-sum",
				},
			},
			wantState: cachestate.StateMissing,
		},
		{
			name: "stale raw checksum keeps bytes with stale state",
			status: map[string]*flagruntime.ObjectStatus{
				listedName: {
					Name: listedName, Kind: flagspec.KindFlagSets, State: flagruntime.ObjectOK,
					Checksum: "public-sum", RawChecksum: otherSum,
				},
			},
			wantState: cachestate.StateStale,
			wantBytes: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var saved []cachestate.Persist

			writer := statewriter.New(func(p cachestate.Persist) { saved = append(saved, p) }, never)
			objects := map[string]cachestate.ObjectState{
				listedName: *objectOf(flagspec.KindFlagSets, rawSum),
			}

			if tt.wantBytes {
				writer.Offer(cachestate.Persist{State: &cachestate.Snapshot{
					Revision: 1,
					Objects:  map[string]cachestate.ObjectState{listedName: *objectOf(flagspec.KindFlagSets, otherSum)},
				}})
				writer.Decided(round(1, flagruntime.OutcomeApplied, true), map[string]*flagruntime.ObjectStatus{
					listedName: {
						Name: listedName, Kind: flagspec.KindFlagSets, State: flagruntime.ObjectOK,
						RawChecksum: otherSum,
					},
				})

				saved = nil
			}

			rev := uint64(1)
			if tt.wantBytes {
				rev = 2
			}

			writer.Offer(cachestate.Persist{State: &cachestate.Snapshot{Revision: rev, Objects: objects}})
			writer.Decided(round(rev, flagruntime.OutcomeApplied, true), tt.status)

			require.Len(t, saved, 1)
			got, ok := saved[0].State.Objects[listedName]
			require.True(t, ok)
			assert.Equal(t, tt.wantState, got.State)

			if tt.wantBytes {
				assert.NotEmpty(t, got.Bytes)
				assert.Equal(t, otherSum, got.Checksum.Value)
			} else {
				assert.Empty(t, got.Bytes)
			}
		})
	}
}
