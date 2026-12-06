package storetest

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// DeltaFixture is the seam through which [RunDeltaContract] drives an adapter that reads incrementally with a
// [deltaset.Set]: one flag file in one store ([DeltaStore]), plus the adapter reading it ([DeltaAdapter]). All times
// are the writer's update times in UTC milliseconds: the suite never reads a clock, and "time passes" only through
// [DeltaAdapter.Advance]. A fixture is used by one goroutine.
type DeltaFixture struct {
	Store   DeltaStore
	Adapter DeltaAdapter
}

// DeltaStore is the data behind the adapter.
type DeltaStore interface {
	// Put writes (inserts or replaces) an item with an update time and a revision.
	Put(key, definition string, updated, rev int64)
	// PutWithoutUpdate writes an item whose writer forgot the update time.
	PutWithoutUpdate(key, definition string)
	// HardDelete removes the item from the store, leaving no trace.
	HardDelete(key string)
	// Tombstone marks the item deleted with an update time (the store's own delete marker).
	Tombstone(key string, updated int64)
	// SkewCount makes the count the store gives differ from the truth by n (count mode only).
	SkewCount(n int)
	// Reads is the number of items the adapter has read from the store since the fixture was made.
	Reads() int
}

// DeltaAdapter is the adapter under test.
type DeltaAdapter interface {
	// Mode is the mode the adapter runs its set in.
	Mode() deltaset.Mode
	// Get is one read through the adapter. flags is what the adapter serves after it (flag key to definition), and on
	// an error what it still serves; notModified is the store's "not modified" answer for an unchanged file.
	Get(ctx context.Context) (flags map[string]string, notModified bool, err error)
	// Advance makes the elapsed source of the adapter move on.
	Advance(d time.Duration)
	// Restart replaces the adapter by a new instance over the same data.
	Restart()
	// FailNextRead makes the next [DeltaAdapter.Get] fail while it reads.
	FailNextRead()
	// Stats is the [deltaset.Stats] of the adapter's set.
	Stats() deltaset.Stats
}

// DeltaFactory makes a fresh fixture over empty data.
type DeltaFactory func(t *testing.T) DeltaFixture

const (
	halfPasses     = 2
	deltaSecondRev = 2
)

const (
	deltaBase     = int64(1_700_000_000_000)
	deltaMinute   = int64(60_000)
	deltaLater    = deltaBase + 10*60_000
	deltaSeedSize = 3
	deltaLoopPass = 40
	// deltaFar is how far past the high water mark a change is put to leave the earlier items outside its overlap.
	deltaFar = 10 * deltaMinute
)

// deltaCase is one row's view of its fixture.
type deltaCase struct {
	t       *testing.T
	store   DeltaStore
	adapter DeltaAdapter
}

type deltaRow struct {
	run  func(c deltaCase)
	name string
}

// RunDeltaContract runs the rows every incremental adapter must pass. A row that a mode makes meaningless skips with
// the reason in its name; every other row runs in both modes, and where the mode changes what is seen, the row says
// what each mode must see.
func RunDeltaContract(t *testing.T, factory DeltaFactory) {
	t.Helper()

	for _, row := range deltaRows() {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			fixture := factory(t)
			row.run(deltaCase{t: t, store: fixture.Store, adapter: fixture.Adapter})
		})
	}
}

func (c deltaCase) seed() {
	c.t.Helper()

	// the high water mark ends at deltaLater, so a later delta reaches back only to deltaLater less the overlap
	c.store.Put("a", "a-def", deltaBase, 0)
	c.store.Put("b", "b-def", deltaBase, 0)
	c.store.Put("c", "c-def", deltaLater, 0)

	flags, notModified, err := c.adapter.Get(c.t.Context())
	require.NoError(c.t, err)
	require.False(c.t, notModified)
	require.Len(c.t, flags, deltaSeedSize)
}

func (c deltaCase) get() (map[string]string, bool) {
	c.t.Helper()

	flags, notModified, err := c.adapter.Get(c.t.Context())
	require.NoError(c.t, err)

	return flags, notModified
}

func deltaReadRows() []deltaRow {
	return []deltaRow{
		{name: "first pass is a full read", run: func(env deltaCase) {
			env.seed()
			assert.Equal(env.t, 1, env.adapter.Stats().FullPasses)
			assert.Equal(env.t, 0, env.adapter.Stats().DeltaPasses)
			assert.Equal(env.t, deltaSeedSize, env.store.Reads())
		}},
		{name: "delta after one change reads only that item", run: func(env deltaCase) {
			env.seed()
			before := env.store.Reads()

			env.store.Put("a", "a2", deltaLater+deltaFar, 0)

			flags, notModified := env.get()
			assert.False(env.t, notModified)
			assert.Equal(env.t, "a2", flags["a"])
			assert.Less(env.t, env.store.Reads()-before, deltaSeedSize, "fewer item reads than the full size")
			assert.Equal(env.t, 1, env.adapter.Stats().DeltaPasses)
			assert.Equal(env.t, 1, env.adapter.Stats().FullPasses)
		}},
		{name: "unchanged pass is not modified", run: func(env deltaCase) {
			env.seed()

			flags, notModified := env.get()
			assert.True(env.t, notModified)
			assert.Len(env.t, flags, deltaSeedSize)
		}},
	}
}

func deltaDeleteRows() []deltaRow {
	return []deltaRow{
		{name: "hard delete: count mode next pass, tombstone mode at the reconcile", run: func(env deltaCase) {
			env.seed()
			env.store.HardDelete("b")

			flags, _ := env.get()

			if env.adapter.Mode() == deltaset.CountMode {
				assert.NotContains(env.t, flags, "b")
				assert.Equal(env.t, 1, env.adapter.Stats().CountMismatches)

				return
			}

			assert.Contains(env.t, flags, "b", "a hard delete leaves no trace for a delta")

			env.adapter.Advance(deltaset.DefaultReconcileEvery)

			flags, _ = env.get()
			assert.NotContains(env.t, flags, "b")
		}},
		{name: "tombstone seen at the next pass", run: func(env deltaCase) {
			env.seed()
			env.store.Tombstone("b", deltaLater)

			flags, notModified := env.get()
			assert.False(env.t, notModified)
			assert.NotContains(env.t, flags, "b")
			assert.Equal(env.t, 1, env.adapter.Stats().TombstonesApplied)
		}},
		{name: "same timestamp write after the high water mark is picked up", run: func(env deltaCase) {
			env.seed()
			env.store.Put("a", "a2", deltaLater, 1)
			flags, _ := env.get()
			require.Equal(env.t, "a2", flags["a"])

			env.store.Put("a", "a3", deltaLater, deltaSecondRev)
			env.store.Put("n", "n-def", deltaLater, 0)

			flags, _ = env.get()
			assert.Equal(env.t, "a3", flags["a"], "the greater revision of one update time wins")
			assert.Equal(env.t, "n-def", flags["n"])
		}},
		{name: "late item inside the overlap is picked up", run: func(env deltaCase) {
			env.seed()
			env.store.Put("a", "a2", deltaLater, 0)
			env.get()

			env.store.Put("late", "late-def", deltaLater-deltaMinute, 0)

			flags, _ := env.get()
			assert.Equal(env.t, "late-def", flags["late"])
		}},
		{
			name: "late item outside the overlap: count mode at once, tombstone mode at the reconcile",
			run: func(env deltaCase) {
				env.seed()
				env.store.Put("a", "a2", deltaLater, 0)
				env.get()

				env.store.Put("late", "late-def", deltaBase+deltaMinute, 0)

				flags, _ := env.get()

				if env.adapter.Mode() == deltaset.CountMode {
					assert.Equal(env.t, "late-def", flags["late"], "the count shows the insert the delta missed")

					return
				}

				assert.NotContains(env.t, flags, "late")

				env.adapter.Advance(deltaset.DefaultReconcileEvery)

				flags, _ = env.get()
				assert.Equal(env.t, "late-def", flags["late"])
			},
		},
		{name: "an older item never overwrites a newer one", run: func(env deltaCase) {
			env.seed()
			env.store.Put("a", "new", deltaLater, 0)
			env.get()

			env.store.Put("a", "old", deltaLater-deltaMinute, 0)

			flags, _ := env.get()
			assert.Equal(env.t, "new", flags["a"])
		}},
	}
}

func deltaFaultRows() []deltaRow {
	return []deltaRow{
		{name: "restart does a full read", run: func(env deltaCase) {
			env.seed()
			env.adapter.Restart()

			flags, notModified := env.get()
			assert.False(env.t, notModified, "a new instance holds no ETag")
			assert.Len(env.t, flags, deltaSeedSize)
			assert.Equal(env.t, 1, env.adapter.Stats().FullPasses)
			assert.Equal(env.t, 0, env.adapter.Stats().DeltaPasses)
		}},
		{name: "writer without update time is counted and caught", run: func(env deltaCase) {
			env.seed()
			env.store.PutWithoutUpdate("x", "x-def")

			flags, _ := env.get()

			if env.adapter.Mode() == deltaset.CountMode {
				assert.Equal(env.t, "x-def", flags["x"], "the count caught the insert")
				assert.Equal(env.t, 1, env.adapter.Stats().CountMismatches)
			} else {
				assert.NotContains(env.t, flags, "x")

				env.adapter.Advance(deltaset.DefaultReconcileEvery)

				flags, _ = env.get()
				assert.Equal(env.t, "x-def", flags["x"], "the reconcile caught it")
			}

			assert.Positive(env.t, env.adapter.Stats().ItemsWithoutUpdate)
		}},
		{name: "a failed read leaves the previous content served", run: func(env deltaCase) {
			env.seed()
			env.store.Put("a", "a2", deltaLater, 0)
			env.adapter.FailNextRead()

			flags, _, err := env.adapter.Get(env.t.Context())
			require.Error(env.t, err)
			assert.Equal(env.t, "a-def", flags["a"])
			assert.Equal(env.t, 0, env.adapter.Stats().DeltaPasses)
			assert.Equal(env.t, 1, env.adapter.Stats().FullPasses)

			flags, _ = env.get()
			assert.Equal(env.t, "a2", flags["a"])
		}},
		{name: "persistent count mismatch does not loop (count mode)", run: func(env deltaCase) {
			if env.adapter.Mode() != deltaset.CountMode {
				env.t.Skip("tombstone mode has no count to disagree")
			}

			env.seed()
			env.store.SkewCount(1)

			for i := range deltaLoopPass {
				env.store.Put("a", fmt.Sprintf("a%d", i), deltaLater+int64(i), 0)
				env.get()
			}

			st := env.adapter.Stats()
			assert.True(env.t, st.Unreconciled)
			assert.Positive(env.t, st.PersistentMismatches)
			assert.Less(env.t, st.FullPasses, deltaLoopPass/halfPasses, "the full reads back off")
		}},
	}
}

func deltaRows() []deltaRow {
	return slices.Concat(deltaReadRows(), deltaDeleteRows(), deltaFaultRows())
}
