package statewriter_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore/internal/statewriter"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	objFlags = "flags-a"
	objSets  = "sets"
	// guard is the number of snapshots that wait before the writer forgets the oldest.
	guard = 64
)

// objectOf is the content of an object: its bytes are its own checksum, so a test reads which content it holds.
func objectOf(kind, content string) *manifestreader.ObjectState {
	return &manifestreader.ObjectState{
		Kind: kind, Format: "yaml", State: manifestreader.StateOK, Bytes: []byte(content),
		Checksum: controlplane.Checksum{Algorithm: "sha256", Value: content},
	}
}

// staleOf is an object that the reader serves from earlier content of its own.
func staleOf(kind, content string) *manifestreader.ObjectState {
	state := objectOf(kind, content)
	state.State, state.Reason = manifestreader.StateStale, "download"

	return state
}

func snapshotWith(revision uint64, flags, sets *manifestreader.ObjectState) manifestreader.Persist {
	return manifestreader.Persist{
		ETag: "etag", Manifest: []byte("manifest"),
		Snapshot: &manifestreader.Snapshot{
			Revision: revision, Generation: revision,
			Objects: map[string]manifestreader.ObjectState{objFlags: *flags, objSets: *sets},
		},
	}
}

func snapshotOf(revision uint64, flags, sets string) manifestreader.Persist {
	return snapshotWith(revision, objectOf(controlplane.KindFlags, flags), objectOf(controlplane.KindFlagSets, sets))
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
		objFlags: {Name: objFlags, Kind: controlplane.KindFlags, State: flagsState, Checksum: flags},
		objSets:  {Name: objSets, Kind: controlplane.KindFlagSets, State: flagruntime.ObjectOK, Checksum: sets},
	}
}

func never() uint64 { return 0 }

// step is one thing that happens to the writer: the reader offers a snapshot, or the engine decides a round.
type step struct {
	offer   *manifestreader.Persist
	result  *flagruntime.RoundResult
	objects map[string]*flagruntime.ObjectStatus
}

// written is what one write handed to the store: the revision, the manifest and, per object, the state and the
// content.
type written struct {
	flags, sets   string
	manifest      string
	flagsChecksum string
	flagsState    manifestreader.State
	revision      uint64
}

func writtenOf(persist *manifestreader.Persist) written {
	return written{
		revision: persist.Snapshot.Revision, flags: string(persist.Snapshot.Objects[objFlags].Bytes),
		sets: string(persist.Snapshot.Objects[objSets].Bytes), flagsState: persist.Snapshot.Objects[objFlags].State,
		manifest: string(persist.Manifest), flagsChecksum: persist.Snapshot.Objects[objFlags].Checksum.Value,
	}
}

// servedOK is the write of a revision whose flags the runtime holds as listed.
func servedOK(revision uint64, flags string) written {
	return written{
		revision: revision, flags: flags, sets: "s1", manifest: "manifest", flagsChecksum: flags,
		flagsState: manifestreader.StateOK,
	}
}

// servedStale is the write of a revision whose flags the runtime holds from earlier content.
func servedStale(revision uint64, manifest, flags, sets string) written {
	return written{
		revision: revision, flags: flags, sets: sets, manifest: manifest, flagsChecksum: flags,
		flagsState: manifestreader.StateStale,
	}
}

func flagsBytesOf(persist *manifestreader.Persist) string {
	return string(persist.Snapshot.Objects[objFlags].Bytes)
}

// The cache directory is handed what the runtime serves, once the engine stored the content, whichever of the offer
// of the snapshot and the decision of the round comes first. What is written names the checksum the runtime holds, with
// the manifest of the generation it runs, and the snapshot of the reader is not changed.
func TestWriter_Decided(t *testing.T) {
	t.Parallel()

	one, two, three := snapshotOf(1, "f1", "s1"), snapshotOf(2, "f2", "s1"), snapshotOf(3, "f3", "s1")
	// the generation 3 could not download its flags object: the reader serves the bytes of the rejected generation 2
	downloadFailed := snapshotWith(3, staleOf(controlplane.KindFlags, "f2"), objectOf(controlplane.KindFlagSets, "s1"))
	downloadFailed.Manifest = []byte("manifest 3")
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
			wantWritten: []written{servedOK(1, "f1"), servedStale(3, "manifest 3", "f1", "s1")},
		},
		{
			name: "an object the engine could not decode is written with the content the runtime holds",
			steps: []step{
				{offer: &one},
				{result: round(1, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", okState)},
				{offer: &two},
				{result: round(2, flagruntime.OutcomeApplied, true), objects: held("f1", "s1", invalid)},
			},
			wantWritten: []written{servedOK(1, "f1"), servedStale(2, "manifest", "f1", "s1")},
		},
		{
			name: "an object the runtime never held is written as missing",
			steps: []step{
				{offer: &one}, {result: round(1, flagruntime.OutcomeApplied, true), objects: held("", "s1", invalid)},
			},
			wantWritten: []written{{
				revision: 1, flags: "", sets: "s1", manifest: "manifest", flagsChecksum: "f1",
				flagsState: manifestreader.StateMissing,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var saved []written

			writer := statewriter.New(func(p manifestreader.Persist) { saved = append(saved, writtenOf(&p)) }, never)

			offered := map[*manifestreader.Persist]string{}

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
				func(p manifestreader.Persist) { saved = append(saved, p.Snapshot.Revision) },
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

// The work of a write grows with the objects of the manifest, not with their square: every object is a lookup in an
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

			var saved []manifestreader.Persist

			writer := statewriter.New(func(p manifestreader.Persist) { saved = append(saved, p) }, never)
			objects := make(map[string]manifestreader.ObjectState, tt.own)
			status := make(map[string]*flagruntime.ObjectStatus, tt.own)

			for i := range tt.own {
				name := fmt.Sprintf("obj-%d", i)
				objects[name] = *objectOf(controlplane.KindFlags, fmt.Sprintf("listed-%d", i))
				status[name] = &flagruntime.ObjectStatus{
					Name: name, Kind: controlplane.KindFlags, State: flagruntime.ObjectOK,
					Checksum: fmt.Sprintf("listed-%d", i),
				}

				if len(tt.waiting) > 0 {
					// the runtime holds earlier content of the object, found in a waiting snapshot only
					status[name].State, status[name].Checksum = flagruntime.ObjectStale, fmt.Sprintf("held-%d", i)
				}
			}

			// the waiting snapshots have a higher revision than the one written: the decision keeps them
			for index, size := range tt.waiting {
				other := make(map[string]manifestreader.ObjectState, size)

				for i := range size {
					// the first snapshot holds the content of the runtime for the objects that have one
					sum := fmt.Sprintf("filler-%d-%d", index, i)
					if index == 0 && i < tt.own {
						sum = fmt.Sprintf("held-%d", i)
					}

					other[fmt.Sprintf("o-%d-%d", index, i)] = *objectOf(controlplane.KindFlags, sum)
				}

				revision := uint64(index + 10)
				writer.Offer(
					manifestreader.Persist{Snapshot: &manifestreader.Snapshot{Revision: revision, Objects: other}},
				)
			}

			writer.Offer(manifestreader.Persist{Snapshot: &manifestreader.Snapshot{Revision: 1, Objects: objects}})
			writer.Decided(round(1, flagruntime.OutcomeApplied, true), status)

			require.Len(t, saved, 1)

			stale := 0

			for _, state := range saved[0].Snapshot.Objects {
				if state.State == manifestreader.StateStale && len(state.Bytes) > 0 {
					stale++
				}
			}

			assert.Equal(t, statewriter.Stats{Waiting: tt.wantWaiting, Indexed: tt.wantIndexed}, writer.Stats())
			assert.Equal(t, tt.wantStaleBytes, stale, "the held content is found in the waiting snapshot")
		})
	}
}
