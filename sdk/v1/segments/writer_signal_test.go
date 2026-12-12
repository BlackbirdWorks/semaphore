package segments_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	batchOf    = 2
	pipelineOf = 2
	oversized  = 100_001 // more member keys than Stat and the metadata count
)

func idsOf(count int) []string {
	out := make([]string, count)
	for i := range count {
		out[i] = "id-" + strconv.Itoa(i)
	}

	return out
}

// TestWriter_Set_batching pins how Set cuts ids into batches and pipelines: 2 ids to a command, 2 commands to a round
// trip, so 4 ids to a call of the store.
func TestWriter_Set_batching(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		seed       []string
		input      []string
		wantShapes [][]int
		wantAdded  int64
		wantRemove int64
		wantWrites int64
	}{
		{name: "nothing to change", seed: idsOf(3), input: idsOf(3), wantShapes: nil},
		{name: "one id", input: idsOf(1), wantShapes: [][]int{{1}}, wantAdded: 1, wantWrites: 1},
		{name: "one batch", input: idsOf(2), wantShapes: [][]int{{2}}, wantAdded: 2, wantWrites: 1},
		{name: "exactly one pipeline", input: idsOf(4), wantShapes: [][]int{{2, 2}}, wantAdded: 4, wantWrites: 2},
		{
			name: "one over a pipeline", input: idsOf(5), wantShapes: [][]int{{2, 2}, {1}}, wantAdded: 5, wantWrites: 3,
		},
		{
			name: "two pipelines and one over", input: idsOf(9), wantShapes: [][]int{{2, 2}, {2, 2}, {1}},
			wantAdded: 9, wantWrites: 5,
		},
		{
			name: "exactly two pipelines", input: idsOf(8), wantShapes: [][]int{{2, 2}, {2, 2}}, wantAdded: 8,
			wantWrites: 4,
		},
		{
			name: "removes are cut the same way", seed: append(idsOf(9), "keep"), input: []string{"keep"},
			wantShapes: [][]int{{2, 2}, {2, 2}, {1}}, wantRemove: 9, wantWrites: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segPlain), tt.seed...)

			writer := newWriter(t, mem, segments.WithSwapShare(0), segments.WithBatchSize(batchOf),
				segments.WithPipeline(pipelineOf))

			rep, err := writer.Set(instantCtx(t), segPlain, tt.input)
			require.NoError(t, err)

			assert.Equal(t, [3]int64{tt.wantAdded, tt.wantRemove, tt.wantWrites},
				[3]int64{rep.Added, rep.Removed, rep.Writes})
			assert.Equal(t, tt.wantShapes, nilShapes(mem.Shapes()))
			assert.Len(t, mem.Members(refOf(segPlain)), len(tt.input))
		})
	}
}

func nilShapes(in [][]int) [][]int {
	if len(in) == 0 {
		return nil
	}

	return in
}

// TestWriter_Set_versions pins the metadata version: one more for each call that changes, none for a call that does
// not or only plans.
func TestWriter_Set_versions(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	writer := newWriter(t, mem, segments.WithSwapShare(0))

	steps := []struct {
		name        string
		wantVersion string
		input       []string
		call        []segments.CallOption
		wantMeta    int64
		wantKey     bool
	}{
		{name: "the first list", input: []string{"a", "b"}, wantVersion: "1", wantMeta: 1, wantKey: true},
		{name: "the same list", input: []string{"b", "a"}, wantVersion: "1", wantMeta: 0},
		{
			name: "a dry run", input: []string{"c"}, call: []segments.CallOption{segments.WithDryRun()},
			wantVersion: "1", wantMeta: 0,
		},
		{name: "a change", input: []string{"a", "c"}, wantVersion: "2", wantMeta: 2, wantKey: true},
		{name: "the same list again", input: []string{"c", "a"}, wantVersion: "2", wantMeta: 0},
	}

	for _, step := range steps {
		rep, err := writer.Set(instantCtx(t), segVIP, step.input, step.call...)
		require.NoError(t, err, step.name)

		assert.Equal(t, step.wantMeta, rep.MetaWritten, step.name)
		assert.Equal(t, step.wantKey, rep.Announced != "", step.name)
		assert.Equal(t, step.wantVersion, mem.Hash(vipMeta)[versionID], step.name)
	}
}

// TestWriter_Set_twoWriters pins one writer for each segment: the second is refused while the first is between two
// calls to the store, and runs after it; the metadata version stays monotonic.
func TestWriter_Set_twoWriters(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	first := newWriter(t, mem, segments.WithSwapShare(0))
	second := newWriter(t, mem, segments.WithSwapShare(0))

	var refused error

	mem.AfterCall("APPLY", func() {
		_, refused = second.Set(instantCtx(t), segVIP, []string{"x"})
	})

	rep, err := first.Set(instantCtx(t), segVIP, []string{"a", "b"})
	require.NoError(t, err)
	require.ErrorIs(t, refused, segments.ErrWriterRunning)
	assert.Equal(t, int64(1), rep.MetaWritten)
	assert.Equal(t, []string{"a", "b"}, mem.Members(refOf(segVIP)))
	assert.False(t, mem.Held(refOf(segVIP)))

	mem.AfterCall("APPLY", nil)

	next, err := second.Set(instantCtx(t), segVIP, []string{"x"})
	require.NoError(t, err)

	assert.Equal(t, int64(2), next.MetaWritten)
	assert.Equal(t, []string{"x"}, mem.Members(refOf(segVIP)))
}

// TestWriter_Set_lostSignal pins that a change is never left unannounced: a swap whose reply was lost still tells the
// relays, and a call that could not tell them is followed by one that does.
func TestWriter_Set_lostSignal(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := refOf(segVIP)
	mem.Seed(ref, "a", "b", "c", "d")

	mem.PlantMeta(vipMeta, &store.MetaWrite{
		UpdatedAt: clock.Now().UTC(), Layout: store.LayoutSet, Mode: modeSnapshot, Members: 4, HasMembers: true,
	})

	mem.LoseReply("REPLACE", 1)
	mem.FailFrom("ANNOUNCE", 1)
	mem.FailFrom("WRITEMETA", 1)

	writer := newWriter(t, mem)

	rep, err := writer.Set(instantCtx(t), segVIP, []string{"a", "x", "y", "z"})
	require.ErrorIs(t, err, segments.ErrPartial)
	require.ErrorIs(t, err, store.ErrMaybeChanged)
	require.ErrorIs(t, err, segments.ErrNotAnnounced)
	require.ErrorIs(t, err, segments.ErrMetaNotWritten)
	assert.Empty(t, rep.Announced)
	assert.Equal(t, []string{"a", "x", "y", "z"}, mem.Members(ref)) // the swap did happen
	assert.Equal(t, "1", mem.Hash(vipMeta)[versionID])              // and nothing told the relays

	mem.Heal("ANNOUNCE")
	mem.Heal("WRITEMETA")

	// the same list: the store already holds it and the record says 4 members, as it does: only what the writer
	// remembers sends the signal
	again, err := writer.Set(instantCtx(t), segVIP, []string{"a", "x", "y", "z"})
	require.NoError(t, err)
	assert.NotEmpty(t, again.Announced)
	assert.Equal(t, int64(2), again.MetaWritten)

	third, err := writer.Set(instantCtx(t), segVIP, []string{"a", "x", "y", "z"})
	require.NoError(t, err)
	assert.Equal(t, [2]any{"", int64(0)}, [2]any{third.Announced, third.MetaWritten}) // told once
}

// TestWriter_Set_swapSignal pins the signal of a swap whose reply was lost, when the relays can be told at once.
func TestWriter_Set_swapSignal(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segVIP), "a", "b", "c", "d")
	mem.LoseReply("REPLACE", 1)

	rep, err := newWriter(t, mem).Set(instantCtx(t), segVIP, []string{"a", "x", "y", "z"})
	require.ErrorIs(t, err, segments.ErrPartial)
	require.ErrorIs(t, err, store.ErrMaybeChanged)
	assert.NotEmpty(t, rep.Announced)
	assert.Equal(t, int64(1), rep.MetaWritten)

	// the reply was lost: the call cannot prove what it did, so the signal is the version alone, through the guarded
	// calls, and the mark stays for the next call to settle
	hash := mem.Hash(vipMeta)
	assert.Contains(t, hash, "pending")
	delete(hash, "pending")
	assert.NotEmpty(t, hash["epoch"])
	delete(hash, "epoch") // random
	assert.Equal(t, metaLost(), hash)
	assert.False(t, mem.Held(refOf(segVIP)))
}

// TestWriter_lookupMode pins what a lookup segment does: in place, the version key left alone, the metadata written.
func TestWriter_lookupMode(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segPlain), "a", "b", "c", "d")

	rep, err := newWriter(t, mem).Set(instantCtx(t), segPlain, []string{"w", "x", "y", "z"}) // every id changes
	require.NoError(t, err)

	assert.False(t, rep.Swapped)
	assert.Empty(t, rep.Announced)
	assert.Empty(t, mem.Version(plainVers))
	plain := mem.Hash(plainMeta)
	assert.NotEmpty(t, plain["epoch"])
	delete(plain, "epoch") // random
	assert.Equal(t, metaOf("4", layoutSet, "lookup"), plain)
	assert.Equal(t, int64(1), rep.MetaWritten)
}

// TestWriter_Add_unknownCount pins that a keys segment too big to count is recorded without a count, not with a wrong
// one.
func TestWriter_Add_unknownCount(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Seed(refOf(segCats), idsOf(oversized)...)

	_, err := newWriter(t, mem).Add(instantCtx(t), segCats, []string{"extra"})
	require.NoError(t, err)

	hash := mem.Hash(catsMeta)
	assert.Equal(t, "1", hash[versionID])
	assert.NotContains(t, hash, "members")
}

// TestWriter_Set_normalisedDuplicates pins that two spellings of one id are one member whichever comes first.
func TestWriter_Set_normalisedDuplicates(t *testing.T) {
	t.Parallel()

	for _, input := range [][]string{{spacedA, "a"}, {"a", spacedA}} {
		mem := segmentstest.NewMemory()

		rep, err := newWriter(
			t,
			mem,
			segments.WithNormalize(segments.NormalizeTrimLower),
		).Set(instantCtx(t), segVIP, input)
		require.NoError(t, err)

		assert.Equal(t, [3]int64{2, 1, 1}, [3]int64{rep.Accepted, rep.Duplicates, rep.Added})
		assert.Equal(t, []string{"a"}, mem.Members(refOf(segVIP)))
	}
}
