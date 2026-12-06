package storetest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// DeltaFixture is the seam through which [RunDeltaContract] drives an adapter that reads incrementally with a
// [deltaset.Set]. One fixture is one flag file in one store, plus the adapter reading it. All times are the writer's
// update times in UTC milliseconds: the suite never reads a clock, and "time passes" only through [DeltaFixture.Advance].
// A fixture is used by one goroutine.
type DeltaFixture interface {
	// Mode is the mode the adapter runs its set in.
	Mode() deltaset.Mode
	// Put writes (inserts or replaces) an item with an update time and a revision.
	Put(key, definition string, updated, rev int64)
	// PutWithoutUpdate writes an item whose writer forgot the update time.
	PutWithoutUpdate(key, definition string)
	// HardDelete removes the item from the store, leaving no trace.
	HardDelete(key string)
	// Tombstone marks the item deleted with an update time (the store's own delete marker).
	Tombstone(key string, updated int64)
	// Get is one read through the adapter. flags is what the adapter serves after it (flag key to definition), and on
	// an error what it still serves; notModified is the store's "not modified" answer for an unchanged file.
	Get(ctx context.Context) (flags map[string]string, notModified bool, err error)
	// Reads is the number of items the adapter has read from the store since the fixture was made.
	Reads() int
	// Advance makes the elapsed source of the adapter move on.
	Advance(d time.Duration)
	// Restart replaces the adapter by a new instance over the same data.
	Restart()
	// FailNextRead makes the next [DeltaFixture.Get] fail while it reads.
	FailNextRead()
	// SkewCount makes the count the store gives differ from the truth by n (count mode only).
	SkewCount(n int)
	// Stats is the [deltaset.Stats] of the adapter's set.
	Stats() deltaset.Stats
}

// DeltaFactory makes a fresh fixture over empty data.
type DeltaFactory func(t *testing.T) DeltaFixture

const (
	deltaBase     = int64(1_700_000_000_000)
	deltaMinute   = int64(60_000)
	deltaLater    = deltaBase + 10*deltaMinute
	deltaSeedSize = 3
	deltaLoopPass = 40
)

type deltaRow struct {
	run  func(t *testing.T, f DeltaFixture)
	name string
}

// RunDeltaContract runs the rows every incremental adapter must pass. A row that a mode makes meaningless skips with
// the reason in its name; every other row runs in both modes, and where the mode changes what is seen, the row says what
// each mode must see.
func RunDeltaContract(t *testing.T, factory DeltaFactory) {
	t.Helper()

	for _, row := range deltaRows() {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			row.run(t, factory(t))
		})
	}
}

func seedDelta(t *testing.T, f DeltaFixture) {
	t.Helper()

	// the high water mark ends at deltaLater, so a later delta reaches back only to deltaLater less the overlap
	f.Put("a", "a-def", deltaBase, 0)
	f.Put("b", "b-def", deltaBase, 0)
	f.Put("c", "c-def", deltaLater, 0)

	flags, notModified, err := f.Get(t.Context())
	require.NoError(t, err)
	require.False(t, notModified)
	require.Len(t, flags, deltaSeedSize)
}

func getDelta(t *testing.T, f DeltaFixture) (map[string]string, bool) {
	t.Helper()

	flags, notModified, err := f.Get(t.Context())
	require.NoError(t, err)

	return flags, notModified
}

func deltaRows() []deltaRow {
	return []deltaRow{
		{name: "first pass is a full read", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			assert.Equal(t, 1, f.Stats().FullPasses)
			assert.Equal(t, 0, f.Stats().DeltaPasses)
			assert.Equal(t, deltaSeedSize, f.Reads())
		}},
		{name: "delta after one change reads only that item", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			before := f.Reads()

			f.Put("a", "a2", deltaLater+10*deltaMinute, 0)

			flags, notModified := getDelta(t, f)
			assert.False(t, notModified)
			assert.Equal(t, "a2", flags["a"])
			assert.Less(t, f.Reads()-before, deltaSeedSize, "fewer item reads than the full size")
			assert.Equal(t, 1, f.Stats().DeltaPasses)
			assert.Equal(t, 1, f.Stats().FullPasses)
		}},
		{name: "unchanged pass is not modified", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)

			flags, notModified := getDelta(t, f)
			assert.True(t, notModified)
			assert.Len(t, flags, deltaSeedSize)
		}},
		{name: "hard delete: count mode next pass, tombstone mode at the reconcile", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.HardDelete("b")

			flags, _ := getDelta(t, f)

			if f.Mode() == deltaset.CountMode {
				assert.NotContains(t, flags, "b")
				assert.Equal(t, 1, f.Stats().CountMismatches)

				return
			}

			assert.Contains(t, flags, "b", "a hard delete leaves no trace for a delta")

			f.Advance(deltaset.DefaultReconcileEvery)

			flags, _ = getDelta(t, f)
			assert.NotContains(t, flags, "b")
		}},
		{name: "tombstone seen at the next pass", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.Tombstone("b", deltaLater)

			flags, notModified := getDelta(t, f)
			assert.False(t, notModified)
			assert.NotContains(t, flags, "b")
			assert.Equal(t, 1, f.Stats().TombstonesApplied)
		}},
		{name: "same timestamp write after the high water mark is picked up", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.Put("a", "a2", deltaLater, 1)
			flags, _ := getDelta(t, f)
			require.Equal(t, "a2", flags["a"])

			f.Put("a", "a3", deltaLater, 2)
			f.Put("n", "n-def", deltaLater, 0)

			flags, _ = getDelta(t, f)
			assert.Equal(t, "a3", flags["a"], "the greater revision of one update time wins")
			assert.Equal(t, "n-def", flags["n"])
		}},
		{name: "late item inside the overlap is picked up", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.Put("a", "a2", deltaLater, 0)
			getDelta(t, f)

			f.Put("late", "late-def", deltaLater-deltaMinute, 0)

			flags, _ := getDelta(t, f)
			assert.Equal(t, "late-def", flags["late"])
		}},
		{name: "late item outside the overlap: count mode at once, tombstone mode at the reconcile", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.Put("a", "a2", deltaLater, 0)
			getDelta(t, f)

			f.Put("late", "late-def", deltaBase+deltaMinute, 0)

			flags, _ := getDelta(t, f)

			if f.Mode() == deltaset.CountMode {
				assert.Equal(t, "late-def", flags["late"], "the count shows the insert the delta missed")

				return
			}

			assert.NotContains(t, flags, "late")

			f.Advance(deltaset.DefaultReconcileEvery)

			flags, _ = getDelta(t, f)
			assert.Equal(t, "late-def", flags["late"])
		}},
		{name: "an older item never overwrites a newer one", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.Put("a", "new", deltaLater, 0)
			getDelta(t, f)

			f.Put("a", "old", deltaLater-deltaMinute, 0)

			flags, _ := getDelta(t, f)
			assert.Equal(t, "new", flags["a"])
		}},
		{name: "restart does a full read", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.Restart()

			flags, notModified := getDelta(t, f)
			assert.False(t, notModified, "a new instance holds no ETag")
			assert.Len(t, flags, deltaSeedSize)
			assert.Equal(t, 1, f.Stats().FullPasses)
			assert.Equal(t, 0, f.Stats().DeltaPasses)
		}},
		{name: "writer without update time is counted and caught", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.PutWithoutUpdate("x", "x-def")

			flags, _ := getDelta(t, f)

			if f.Mode() == deltaset.CountMode {
				assert.Equal(t, "x-def", flags["x"], "the count caught the insert")
				assert.Equal(t, 1, f.Stats().CountMismatches)
			} else {
				assert.NotContains(t, flags, "x")

				f.Advance(deltaset.DefaultReconcileEvery)

				flags, _ = getDelta(t, f)
				assert.Equal(t, "x-def", flags["x"], "the reconcile caught it")
			}

			assert.Positive(t, f.Stats().ItemsWithoutUpdate)
		}},
		{name: "a failed read leaves the previous content served", run: func(t *testing.T, f DeltaFixture) {
			seedDelta(t, f)
			f.Put("a", "a2", deltaLater, 0)
			f.FailNextRead()

			flags, _, err := f.Get(t.Context())
			require.Error(t, err)
			assert.Equal(t, "a-def", flags["a"])
			assert.Equal(t, 0, f.Stats().DeltaPasses)
			assert.Equal(t, 1, f.Stats().FullPasses)

			flags, _ = getDelta(t, f)
			assert.Equal(t, "a2", flags["a"])
		}},
		{name: "persistent count mismatch does not loop (count mode)", run: func(t *testing.T, f DeltaFixture) {
			if f.Mode() != deltaset.CountMode {
				t.Skip("tombstone mode has no count to disagree")
			}

			seedDelta(t, f)
			f.SkewCount(1)

			for i := range deltaLoopPass {
				f.Put("a", fmt.Sprintf("a%d", i), deltaLater+int64(i), 0)
				getDelta(t, f)
			}

			st := f.Stats()
			assert.True(t, st.Unreconciled)
			assert.Positive(t, st.PersistentMismatches)
			assert.Less(t, st.FullPasses, deltaLoopPass/2, "the full reads back off")
		}},
	}
}
