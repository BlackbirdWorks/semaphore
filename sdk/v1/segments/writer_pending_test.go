package segments_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	sharedKey  = "shared:key"
	pendingKey = "pending"
	versionID  = "version"
)

type panicSource struct{}

// callResult is the result of a call of the writer, so that a row can hold the call.
type callResult struct {
	rep *segments.Report
	err error
}

type markedCall func(context.Context, *segments.Writer, segmentpending.Mark) callResult

// badMetaStore is a store whose metadata record cannot be decoded.
type badMetaStore struct{ *segmentstest.Memory }

func seedMeta(t *testing.T, mem *segmentstest.Memory, members int64) {
	t.Helper()

	mem.PlantMeta(vipMeta, &store.MetaWrite{
		UpdatedAt: clock.Now().UTC(), Layout: store.LayoutSet, Mode: modeSnapshot, Members: members, HasMembers: true,
	})
}

func countCalls(mem *segmentstest.Memory, from int, call string) int {
	total := 0

	for _, got := range mem.Calls()[from:] {
		if got == call {
			total++
		}
	}

	return total
}

// TestWriter_Set_diesBeforeSignal pins the durable pending mark: a writer that applied an equal-size change and never
// told the relays (its process died: here, the signal failed and a new writer takes over) leaves the mark in the
// store, so the same list from a new writer announces exactly once.
func TestWriter_Set_diesBeforeSignal(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b")
	seedMeta(t, mem, 2)

	mem.FailFrom("ANNOUNCE", 1)
	mem.FailFrom("WRITEMETA", 1)

	_, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(instantCtx(t), segVIP, []string{"a", "c"})
	require.ErrorIs(t, err, segments.ErrNotAnnounced)
	assert.Equal(t, []string{"a", "c"}, mem.Members(ref))
	assert.NotEmpty(t, mem.Hash(vipMeta)[pendingKey])
	assert.Equal(t, "1", mem.Hash(vipMeta)[versionID])

	mem.Heal("ANNOUNCE")
	mem.Heal("WRITEMETA")

	before := len(mem.Calls())
	next := newWriter(t, mem, segments.WithSwapShare(0)) // a new process: it remembers nothing

	rep, err := next.Set(instantCtx(t), segVIP, []string{"c", "a"})
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Announced)
	assert.Equal(t, int64(2), rep.MetaWritten)
	assert.Equal(t, 1, countCalls(mem, before, announceVIP))
	assert.NotContains(t, mem.Hash(vipMeta), pendingKey)

	again, err := next.Set(instantCtx(t), segVIP, []string{"a", "c"})
	require.NoError(t, err)
	assert.Equal(t, [2]any{"", int64(0)}, [2]any{again.Announced, again.MetaWritten})
	assert.Equal(t, 1, countCalls(mem, before, announceVIP))
}

// TestWriter_Bump_refusedWhileAWriterRuns pins the lock rule of Bump: it runs between the pending mark of a Set and
// its first batch, is refused with ErrWriterRunning and writes nothing, so it cannot clear the mark of that running
// Set: when the Set then dies, the next call still finds the mark and announces.
func TestWriter_Bump_refusedWhileAWriterRuns(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b")
	seedMeta(t, mem, 2)

	setter := newWriter(t, mem, segments.WithSwapShare(0))
	bumper := newWriter(t, mem, segments.WithSwapShare(0))

	var (
		bumped     *segments.Report
		bumpErr    error
		markDuring string
	)

	mem.AfterCall("SETPENDING", func() { // the Set has marked the change and not yet written a batch
		mem.AfterCall("SETPENDING", nil)

		bumped, bumpErr = bumper.Bump(instantCtx(t), segVIP)
		markDuring = mem.Hash(vipMeta)[pendingKey]

		mem.FailFrom("APPLY", 1) // now the Set dies: its batch, its announcement and its record all fail
		mem.FailFrom("ANNOUNCE", 1)
		mem.FailFrom("WRITEMETA", 1)
	})

	_, err := setter.Set(instantCtx(t), segVIP, []string{"a", "c"})
	require.ErrorIs(t, err, segments.ErrPartial)
	require.ErrorIs(t, bumpErr, segments.ErrWriterRunning)
	assert.Empty(t, bumped.Announced)
	assert.Zero(t, bumped.MetaWritten)
	assert.NotEmpty(t, markDuring, "the Bump left the mark of the running Set")
	assert.Equal(t, markDuring, mem.Hash(vipMeta)[pendingKey])

	mem.Heal("APPLY")
	mem.Heal("ANNOUNCE")
	mem.Heal("WRITEMETA")

	// a change that never reached the relays after the Bump: the next call finds the mark and announces
	rep, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(instantCtx(t), segVIP, []string{"a", "c"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "c"}, mem.Members(ref))
	assert.NotEmpty(t, rep.Announced)
	assert.NotContains(t, mem.Hash(vipMeta), pendingKey)
}

// TestWriter_Bump_recoversOlderMark pins that a Bump that finds the segment free clears the mark that a writer that
// died left, and releases its lock.
func TestWriter_Bump_recoversOlderMark(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b")
	seedMeta(t, mem, 2)

	mem.Fail("WRITEMETA", 1)

	_, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(instantCtx(t), segVIP, []string{"a", "c"})
	require.ErrorIs(t, err, segments.ErrMetaNotWritten)
	require.NotEmpty(t, mem.Hash(vipMeta)[pendingKey])

	rep, err := newWriter(t, mem).Bump(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Announced)
	assert.NotContains(t, mem.Hash(vipMeta), pendingKey)
	assert.False(t, mem.Held(ref))
}

func TestWriter_Add_nothingNewDropsMark(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segVIP), "a")
	seedMeta(t, mem, 1)

	rep, err := newWriter(t, mem).Add(instantCtx(t), segVIP, []string{"a"})
	require.NoError(t, err)
	assert.Equal(t, [2]any{"", int64(0)}, [2]any{rep.Announced, rep.MetaWritten})
	assert.NotContains(t, mem.Hash(vipMeta), pendingKey)
	assert.Equal(t, 1, countCalls(mem, 0, "CLEARPENDING "+vipMeta))
}

func TestWriter_Set_markFails(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a")
	mem.FailFrom("SETPENDING", 1)

	_, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(instantCtx(t), segVIP, []string{"a", "b"})
	require.ErrorIs(t, err, segments.ErrNotMarked)
	require.NotErrorIs(t, err, segments.ErrMetaNotWritten)
	assert.Equal(t, []string{"a"}, mem.Members(ref)) // nothing was written without the mark
}

// TestNew_keyCollisions pins that two keys of one definition or of two definitions never meet.
func TestNew_keyCollisions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		wantText string
		defs     []segments.Definition
		wantErr  bool
	}{
		{
			name: "a member key that is the version key of another",
			defs: []segments.Definition{{Name: "a", Key: sharedKey}, {Name: "b", VersionKey: sharedKey}}, wantErr: true,
			wantText: "the version key of segment b meets the member key of segment a",
		},
		{
			name: "a version key that is its own member key",
			defs: []segments.Definition{{Name: "a", Key: sharedKey, VersionKey: sharedKey}}, wantErr: true,
			wantText: "the member key of segment a meets the version key of segment a",
		},
		{
			name:    "two segments with one version key",
			defs:    []segments.Definition{{Name: "a", VersionKey: sharedKey}, {Name: "b", VersionKey: sharedKey}},
			wantErr: true, wantText: "the version key of segment b meets the version key of segment a",
		},
		{
			name: "a member key that is the metadata key of another",
			defs: []segments.Definition{{Name: "a"}, {Name: "b", Key: "semaphore:segment:{a}:meta"}}, wantErr: true,
			wantText: "the member key of segment b meets the metadata key of segment a",
		},
		{
			name: "a member key that is its own metadata key",
			defs: []segments.Definition{{Name: "a", Key: "semaphore:segment:{a}:meta"}}, wantErr: true,
			wantText: "the member key of segment a meets the metadata key of segment a",
		},
		{
			name: "a member key that is the lock key of another",
			defs: []segments.Definition{{Name: "a", Key: "x"}, {Name: "b", Key: "{x}:import:lock"}}, wantErr: true,
			wantText: "the member key of segment b meets the lock key of segment a",
		},
		{
			name: "a version key under the prefix of a keys layout segment",
			defs: []segments.Definition{
				{Name: "a", Key: "p:", Layout: segments.LayoutKeys, Mode: segments.ModeLookup},
				{Name: "b", VersionKey: "p:version"},
			},
			wantErr:  true,
			wantText: "the version key of segment b meets the member key prefix of segment a",
		},
		{
			name: "distinct keys",
			defs: []segments.Definition{
				{Name: "a", Key: "k1", VersionKey: "v1"}, {Name: "b", Key: "k2", VersionKey: "v2"},
			},
		},
		{
			name: "a keys layout segment keeps its control keys under its own prefix",
			defs: []segments.Definition{
				{
					Name: "a", Key: "p:{a}:", Layout: segments.LayoutKeys, Mode: segments.ModeLookup,
					VersionKey: "p:{a}:version",
				},
				{Name: "b", Key: "q:", VersionKey: "q-version"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := segments.New(segmentstest.NewMemory(), tt.defs)
			if !tt.wantErr {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, segments.ErrKeyOverlap)
			assert.Contains(t, err.Error(), tt.wantText)
		})
	}
}

// TestWriter_reservedMembers pins that an id that would be a key of the writer's own (lock, import, metadata or
// version key) is rejected before any command, for Add and Remove, and counted.
func TestWriter_reservedMembers(t *testing.T) {
	t.Parallel()

	const prefix = "{cats}:"

	tests := []struct {
		name        string
		id          string
		opts        []segments.Option
		wantInvalid int64
		wantAdded   int64
	}{
		{name: "the lock key", id: ":import:lock", wantInvalid: 1},
		{name: "an import key", id: ":import:last", wantInvalid: 1},
		{name: "a staging key", id: ":import:abc:new", wantInvalid: 1},
		{name: "the metadata key", id: "meta", wantInvalid: 1},
		{name: "the version key", id: versionID, wantInvalid: 1},
		{
			name: "the metadata key under a custom prefix", id: "meta", wantInvalid: 1,
			opts: []segments.Option{segments.WithKeyPrefix("pfx:")},
		},
		{name: "a member that looks alike", id: "import:lock", wantAdded: 1},
		{name: "an ordinary member", id: "alice", wantAdded: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key := "semaphore:segment:" + prefix
			if len(tt.opts) > 0 {
				key = "pfx:" + prefix
			}

			defs := []segments.Definition{{
				Name: "cats", Key: key, Mode: segments.ModeLookup, Layout: segments.LayoutKeys,
				VersionKey: key + versionID,
			}}

			for _, remove := range []bool{false, true} {
				mem := segmentstest.NewMemory()

				writer, err := segments.New(mem, defs, tt.opts...)
				require.NoError(t, err)

				var rep *segments.Report

				if remove {
					rep, err = writer.Remove(instantCtx(t), "cats", []string{tt.id})
				} else {
					rep, err = writer.Add(instantCtx(t), "cats", []string{tt.id})
				}

				require.NoError(t, err)
				assert.Equal(t, tt.wantInvalid, rep.Rejected.Invalid)
				assert.Equal(t, int64(1), tt.wantInvalid+rep.Accepted)

				if !remove {
					assert.Equal(t, tt.wantAdded, rep.Added)
				}

				if tt.wantInvalid > 0 {
					assert.Equal(t, 0, countCalls(mem, 0, "APPLY cats"))

					found, containsErr := writer.Contains(instantCtx(t), "cats", tt.id)
					require.NoError(t, containsErr)
					assert.Equal(t, []bool{false}, found)
				}
			}
		})
	}
}

// TestWriter_Set_swapLeavesNoGap: a swap keeps the lock with its writer until the change is recorded, so another writer
// that comes in right after the swap is refused: the record of the first writer counts the members that it swapped in.
func TestWriter_Set_swapLeavesNoGap(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b")
	seedMeta(t, mem, 2)

	first := newWriter(t, mem)
	second := newWriter(t, mem)

	var addErr error

	hook := func() { // the first writer has swapped and still holds the lock: the second is refused
		mem.AfterCall("REPLACE", nil)
		mem.AfterCall("COUNT", nil)

		_, addErr = second.Add(instantCtx(t), segVIP, []string{"e"})
	}

	mem.AfterCall("REPLACE", hook)
	mem.AfterCall("COUNT", hook) // a writer that counts by a command of its own is stale from here

	rep, err := first.Set(instantCtx(t), segVIP, []string{"c", "d"})
	require.NoError(t, err)
	require.ErrorIs(t, addErr, segments.ErrWriterRunning)
	assert.True(t, rep.Swapped)
	assert.Equal(t, []string{"c", "d"}, mem.Members(ref))
	assert.Equal(t, "2", mem.Hash(vipMeta)["members"])
}

// TestWriter_Set_panickingSource pins that the lock is released when the source of the members panics.
func TestWriter_Set_panickingSource(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	writer := newWriter(t, mem)

	require.PanicsWithValue(t, "source failed", func() {
		//nolint:errcheck // test checks concurrency or faults; return error not under test
		_, _ = writer.SetFrom(instantCtx(t), segVIP, stream(panicSource{}))
	})
	assert.False(t, mem.Held(ref))
}

func (panicSource) Next() (segmentadmin.Record, error) { panic("source failed") }

// TestWriter_Set_keysLostReply pins that after a keys layout update whose reply was lost the metadata keeps no count:
// the confirmed changes are not the members that the store holds.
func TestWriter_Set_keysLostReply(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segCats)
	mem.Seed(ref, "a")
	mem.LoseReply("APPLY", 1)

	rep, err := newWriter(t, mem).Set(instantCtx(t), segCats, []string{"a", "b"})
	require.ErrorIs(t, err, segments.ErrPartial)
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref)) // the change was made, its reply was lost
	assert.Equal(t, int64(1), rep.MetaWritten)
	assert.NotContains(t, mem.Hash(catsMeta), "members")
}

func call(rep *segments.Report, err error) callResult { return callResult{rep: rep, err: err} }

// TestWriter_BumpRecord_lockHeld: Bump and Record take the lock of the segment like every write. While another writer
// holds it they fail with ErrWriterRunning and write nothing: no version key, no metadata, the mark stays.
func TestWriter_BumpRecord_lockHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call markedCall
		name string
	}{
		{name: "bump", call: func(ctx context.Context, w *segments.Writer, _ segmentpending.Mark) callResult {
			return call(w.Bump(ctx, segVIP))
		}},
		{name: "record", call: func(ctx context.Context, w *segments.Writer, mark segmentpending.Mark) callResult {
			return call(segmentpending.Record(ctx, w, segVIP, mark))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segVIP), "a", "b")

			writer := newWriter(t, mem)
			mark, err := markUnderLock(t, mem, writer, segVIP)
			require.NoError(t, err)

			wantMark := mem.Hash(vipMeta)[pendingKey]
			require.NotEmpty(t, wantMark)

			held, err := mem.Lock(instantCtx(t), refOf(segVIP), otherToken, time.Hour)
			require.NoError(t, err)
			require.True(t, held)

			before := len(mem.Calls())

			res := tt.call(instantCtx(t), writer, mark)
			rep := res.rep
			require.ErrorIs(t, res.err, segments.ErrWriterRunning)
			assert.Empty(t, rep.Announced)
			assert.Zero(t, rep.MetaWritten)
			assert.Zero(t, countCalls(mem, before, announceVIP))
			assert.Zero(t, countCalls(mem, before, metaVIP))
			assert.Equal(t, map[string]string{pendingKey: wantMark}, mem.Hash(vipMeta))
			assert.Empty(t, mem.Version(vipVersion))
		})
	}
}

// TestWriter_MarkPending: the call sets a fresh mark of its own whatever was there, reports every failure without a
// member id, and writes nothing when it fails.
func TestWriter_MarkPending(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		setup   func(*segmentstest.Memory)
		name    string
		segment string
		wantOld string
		wantAny bool
	}{
		{name: "no mark yet", segment: segVIP, wantAny: true},
		{
			name: "a mark that is there is replaced", segment: segVIP, wantOld: "old", wantAny: true,
			setup: func(mem *segmentstest.Memory) {
				mem.Mark(vipMeta, "old")
			},
		},
		{
			name: "the write fails", segment: segVIP, wantErr: segments.ErrNotMarked,
			setup: func(mem *segmentstest.Memory) { mem.FailFrom("SETPENDING", 1) },
		},
		{name: "unknown segment", segment: segNope, wantErr: segments.ErrUnknownSegment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.setup != nil {
				tt.setup(mem)
			}

			_, err := markUnderLock(t, mem, newWriter(t, mem), tt.segment)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			pending, has := mem.Hash(vipMeta)["pending"]
			assert.Equal(t, tt.wantAny, has)
			assert.NotEqual(t, "old", pending, "the mark is the call's own")
			assert.NotContains(t, mem.Hash(vipMeta), "version", "the version is not touched")
		})
	}
}

// TestWriter_MarkPending_noGap: the mark that a writer sets between the moment another writer looks at the store and
// the moment that one sets its own is never overwritten unseen. Writer C sets a mark and fails its announcement in
// the gap; the swap importer A then sets its mark (the store tells it that it replaced one), its swap fails provably,
// and Unmark leaves the mark: C's change is still marked, and a repeat of C's call tells the relays.
func TestWriter_MarkPending_noGap(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b")

	changeAndFail := func() {
		mem.FailFrom("ANNOUNCE", 1)

		_, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(instantCtx(t), segVIP, []string{"c", "d", "e"})
		require.ErrorIs(t, err, segments.ErrNotAnnounced)

		mem.Heal("ANNOUNCE")
	}

	ran := false

	mem.AfterCall("META", func() { // a read of the mark (a store that reads before it sets): C runs in that gap
		mem.AfterCall("META", nil)

		ran = true

		changeAndFail()
	})

	writer := newWriter(t, mem)

	mark, err := markUnderLock(t, mem, writer, segVIP)
	require.NoError(t, err)

	if !ran {
		mem.AfterCall("META", nil)
		changeAndFail() // the mark is set in one step: C comes after it and replaces it
	}

	require.NoError(t, segmentpending.Unmark(instantCtx(t), writer, segVIP, mark)) // the swap of A failed provably
	assert.Contains(t, mem.Hash(vipMeta), pendingKey, "the change of C stays marked")

	rep, err := newWriter(t, mem, segments.WithSwapShare(0)).Set(instantCtx(t), segVIP, []string{"c", "d", "e"})
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Announced, "the repeat tells the relays")
}

// TestWriter_Record_laterMarkStays: a mark that another writer sets after the record read the store is never cleared
// by the record: the clear compares ids.
func TestWriter_Record_laterMarkStays(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segVIP), "a", "b")

	writer := newWriter(t, mem)
	mark, err := markUnderLock(t, mem, writer, segVIP)
	require.NoError(t, err)

	mem.AfterCall("META", func() { // the record has read its mark: another writer marks a new change
		mem.AfterCall("META", nil)
		mem.Mark(vipMeta, "later")
	})

	rep, err := segmentpending.Record(instantCtx(t), writer, segVIP, mark, segmentpending.WithKeyWritten())
	require.NoError(t, err)
	assert.Empty(t, rep.Announced, "the mark that the record read was its own")
	assert.Equal(t, "later", mem.Hash(vipMeta)[pendingKey])
}

// TestWriter_Record_metaReadFailsOnARepeat: a record that is sent again with the mark that a first record already
// ended, while only the read of the metadata fails, is an error that writes nothing: it does not take the failed read
// for "the mark is gone" and raise the version a second time.
func TestWriter_Record_metaReadFailsOnARepeat(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segVIP), "a", "b")

	writer := newWriter(t, mem)
	mark, err := markUnderLock(t, mem, writer, segVIP)
	require.NoError(t, err)

	_, err = segmentpending.Record(instantCtx(t), writer, segVIP, mark, segmentpending.WithKeyWritten())
	require.NoError(t, err)

	version := mem.Hash(vipMeta)["version"]
	writes := countCalls(mem, 0, metaVIP)

	mem.Fail("META", 1)

	_, err = segmentpending.Record(instantCtx(t), writer, segVIP, mark, segmentpending.WithKeyWritten())
	require.ErrorIs(t, err, segments.ErrMetaUnreadable)
	assert.Equal(t, version, mem.Hash(vipMeta)["version"], "the version is not raised again")
	assert.Equal(t, writes, countCalls(mem, 0, metaVIP), "the metadata is not written again")
}

// TestWriter_Unmark: only the id of the mark is cleared, and a mark that replaced another one stays.
func TestWriter_Unmark(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		old         string
		takeOver    string
		wantPending bool
	}{
		{name: "own mark is cleared"},
		{name: "a mark that replaced another stays", old: "old", wantPending: true},
		{name: "another writer's later mark stays", takeOver: "later", wantPending: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			if tt.old != "" {
				mem.Mark(vipMeta, tt.old)
			}

			writer := newWriter(t, mem)
			mark, err := markUnderLock(t, mem, writer, segVIP)
			require.NoError(t, err)

			if tt.takeOver != "" {
				mem.Mark(vipMeta, tt.takeOver)
			}

			require.NoError(t, segmentpending.Unmark(instantCtx(t), writer, segVIP, mark))

			_, has := mem.Hash(vipMeta)["pending"]
			assert.Equal(t, tt.wantPending, has)
		})
	}

	t.Run("the clear fails", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		writer := newWriter(t, mem)
		mark, err := markUnderLock(t, mem, writer, segVIP)
		require.NoError(t, err)

		mem.FailFrom("CLEARPENDING", 1)
		require.ErrorIs(t, segmentpending.Unmark(instantCtx(t), writer, segVIP, mark), segments.ErrMetaNotWritten)
	})

	t.Run("zero mark and unknown segment", func(t *testing.T) {
		t.Parallel()

		mem := segmentstest.NewMemory()
		writer := newWriter(t, mem)
		mark, err := markUnderLock(t, mem, writer, segVIP)
		require.NoError(t, err)

		require.ErrorIs(
			t,
			segmentpending.Unmark(instantCtx(t), writer, segVIP, segmentpending.Mark{}),
			segmentpending.ErrNoPendingMark,
		)
		require.ErrorIs(t, segmentpending.Unmark(instantCtx(t), writer, segNope, mark), segments.ErrUnknownSegment)
	})
}

// TestWriter_Add_pendingMarkUnreadable: a changing call that cannot read the earlier mark writes no member.
func TestWriter_Add_pendingMarkUnreadable(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.FailFrom("META", 1)

	_, err := newWriter(t, mem).Add(instantCtx(t), segVIP, []string{"a"})
	require.ErrorIs(t, err, segments.ErrMetaUnreadable)
	require.NotErrorIs(t, err, segments.ErrMetaNotWritten)
	assert.Empty(t, mem.Members(refOf(segVIP)))
}

// TestWriter_Bump_pendingMarkUnreadable: a bump that cannot read the pending mark does not take it for "no mark": it
// writes neither the version key nor the metadata, and says so.
func TestWriter_Bump_pendingMarkUnreadable(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.FailFrom("META", 1)

	rep, err := newWriter(t, mem).Bump(instantCtx(t), segVIP)
	require.ErrorIs(t, err, segments.ErrMetaUnreadable)
	require.NotErrorIs(t, err, segments.ErrMetaNotWritten)
	assert.Empty(t, rep.Announced)
	assert.Equal(t, 0, countCalls(mem, 0, announceVIP))
	assert.Equal(t, 0, countCalls(mem, 0, metaVIP))
}

// TestWriter_noChange: a call that changes nothing leaves no mark and raises no version, on the in-memory store.
func TestWriter_noChange(t *testing.T) {
	t.Parallel()

	segmenttest.RunNoChange(t, func(*testing.T) store.Store { return segmentstest.NewMemory() })
}

func (badMetaStore) Meta(context.Context, string) (store.Meta, bool, error) {
	return store.Meta{}, false, segments.ErrBadMeta
}

// TestWriter_Bump_repairsUndecodableMeta: a record that cannot be decoded is what bump rewrites, so the read error is
// not a stop (it is for a store that fails).
func TestWriter_Bump_repairsUndecodableMeta(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer, err := segments.New(badMetaStore{Memory: mem}, definitions())
	require.NoError(t, err)

	rep, err := writer.Bump(instantCtx(t), segVIP)
	require.NoError(t, err)
	assert.NotEmpty(t, rep.Announced)
	assert.Equal(t, int64(1), rep.MetaWritten)
	assert.Equal(t, 1, countCalls(mem, 0, metaVIP))
}
