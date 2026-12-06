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
// [deltaset.Group]: one flag file in one store ([DeltaStore]), plus the adapter reading it ([DeltaAdapter]). All times
// are the writer's update times in UTC milliseconds: the suite never reads a clock, and "time passes" only through
// [DeltaAdapter.Advance]. A fixture is used by one goroutine.
//
// The required methods can all be done against a real store or an emulator by writing and reading through its
// ordinary API. What a store cannot do is an optional interface that the Store or the Adapter implements; a row that
// needs one the fixture lacks is skipped, and the skip names the interface.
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
	// Reads is the number of items the adapter has read from the store since the fixture was made (a counting
	// wrapper of the client or the emulator).
	Reads() int
}

// Tombstoner is implemented by a store that has a delete marker (tombstone mode adapters).
type Tombstoner interface {
	// Tombstone marks the item deleted with an update time.
	Tombstone(key string, updated int64)
}

// CountSkewer is implemented by a store whose count can differ from its items (a separate index or counter, as a
// Valkey sorted set has). A SQL or document store that counts its own rows cannot.
type CountSkewer interface {
	// SkewCount makes the count the store gives differ from the number of live items by n.
	SkewCount(n int)
}

// StoreClock is implemented by a store whose adapter reads the time of the store with each pass (a database server
// clock) and gives it to the set.
type StoreClock interface {
	// SetStoreNow sets the time of the store, in UTC milliseconds.
	SetStoreNow(ms int64)
}

// ReadPanicker is implemented by an adapter whose next store read can be made to panic.
type ReadPanicker interface {
	// PanicNextRead makes the next [DeltaAdapter.Get] panic while it reads.
	PanicNextRead()
}

// SecondFile is implemented by an adapter that serves more than one file.
type SecondFile interface {
	// SecondFile is a fixture over another file of the SAME adapter instance (its own data and read faults).
	SecondFile() DeltaFixture
}

// DeltaAdapter is the adapter under test.
type DeltaAdapter interface {
	// Mode is the mode the adapter runs its sets in.
	Mode() deltaset.Mode
	// Get is one read through the adapter. flags is what the adapter serves after it (flag key to definition), and on
	// an error what it still serves; notModified is the answer for an unchanged file.
	Get(ctx context.Context) (flags map[string]string, notModified bool, err error)
	// Advance makes the elapsed source of the adapter move on.
	Advance(d time.Duration)
	// Restart replaces the adapter by a new instance over the same data.
	Restart()
	// FailNextRead makes the next [DeltaAdapter.Get] fail while it reads.
	FailNextRead()
	// Stats is the [deltaset.Stats] of the set of the file.
	Stats() deltaset.Stats
}

// DeltaFactory makes a fresh fixture over empty data.
type DeltaFactory func(t *testing.T) DeltaFixture

const (
	deltaSecondRev = 2
	deltaSkew      = 2
	deltaBase      = int64(1_700_000_000_000)
	deltaMinute    = int64(60_000)
	deltaLater     = deltaBase + 10*60_000
	deltaSeedSize  = 3
	deltaLoopPass  = 40
	deltaYear      = 365 * 24 * 60 * deltaMinute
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

// RunDeltaContract runs the rows every incremental adapter must pass, in the mode the adapter reports. A row that a
// mode makes meaningless, or that needs an optional interface the fixture lacks, skips with the reason in the skip.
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

// deleteKey is the store's way of deleting in the mode of the adapter: a tombstone when it has them.
func (c deltaCase) deleteKey(key string, updated int64) {
	c.t.Helper()

	if tomb, ok := c.store.(Tombstoner); ok && c.adapter.Mode() == deltaset.TombstoneMode {
		tomb.Tombstone(key, updated)

		return
	}

	c.store.HardDelete(key)
}

// fullDue moves the elapsed source past the backstop, which every mode reads fully.
func (c deltaCase) fullDue() { c.adapter.Advance(deltaset.DefaultBackstopEvery) }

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
		{name: "equal version with different bytes is picked up", run: func(env deltaCase) {
			env.seed()
			env.store.Put("a", "a2", deltaLater, 0)
			flags, _ := env.get()
			require.Equal(env.t, "a2", flags["a"])

			env.store.Put("a", "a3", deltaLater, 0)

			flags, notModified := env.get()
			assert.False(env.t, notModified)
			assert.Equal(env.t, "a3", flags["a"])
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
			tomb, ok := env.store.(Tombstoner)
			if !ok {
				env.t.Skip("the store does not implement Tombstoner")
			}

			env.seed()
			tomb.Tombstone("b", deltaLater)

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
		{name: "an older item never overwrites a newer one in a delta", run: func(env deltaCase) {
			env.seed()
			env.store.Put("a", "new", deltaLater, 0)
			env.get()

			env.store.Put("a", "old", deltaLater-deltaMinute, 0)

			flags, _ := env.get()
			assert.Equal(env.t, "new", flags["a"])
		}},
	}
}

// deltaAuthorityRows are the rows of the rule that a full read is the truth.
func deltaAuthorityRows() []deltaRow {
	return []deltaRow{
		{
			name: "full read is authoritative: a re-created item with a lower update time appears",
			run: func(env deltaCase) {
				env.seed()
				env.deleteKey("a", deltaLater+deltaFar)
				flags, _ := env.get()
				require.NotContains(env.t, flags, "a")

				env.store.Put("a", "a-new", deltaBase, 0)
				env.fullDue()

				flags, _ = env.get()
				assert.Equal(env.t, "a-new", flags["a"])
			},
		},
		{name: "full read is authoritative: a store restored to older content is served", run: func(env deltaCase) {
			env.seed()
			env.store.Put("a", "a-new", deltaLater+deltaFar, 0)
			flags, _ := env.get()
			require.Equal(env.t, "a-new", flags["a"])

			env.store.Put("a", "a-restored", deltaBase, 0)
			env.fullDue()

			flags, notModified := env.get()
			assert.False(env.t, notModified)
			assert.Equal(env.t, "a-restored", flags["a"])
		}},
		{name: "a far-future update time does not hide later updates", run: func(env deltaCase) {
			env.seed()

			clock, hasClock := env.store.(StoreClock)
			if hasClock {
				clock.SetStoreNow(deltaLater)
			}

			env.store.Put("b", "b-poison", deltaLater+deltaYear, 0)
			flags, _ := env.get()
			require.Equal(env.t, "b-poison", flags["b"], "the item itself is applied")

			env.store.Put("a", "a2", deltaLater+deltaMinute, 0)

			flags, _ = env.get()
			if hasClock {
				assert.Equal(env.t, "a2", flags["a"], "with the store time, the next pass sees it")
				assert.Positive(env.t, env.adapter.Stats().FutureItems)

				return
			}

			env.fullDue()

			flags, _ = env.get()
			assert.Equal(env.t, "a2", flags["a"], "without it, the next full read sees it")
		}},
		{name: "an item without update time is picked up at every pass", run: func(env deltaCase) {
			env.seed()
			env.store.PutWithoutUpdate("x", "x1")
			env.fullDue()

			flags, _ := env.get()
			require.Equal(env.t, "x1", flags["x"])
			assert.Equal(env.t, 1, env.adapter.Stats().ItemsWithoutUpdate, "a gauge of the held set")

			env.store.PutWithoutUpdate("x", "x2")

			flags, notModified := env.get()
			assert.False(env.t, notModified)
			assert.Equal(env.t, "x2", flags["x"], "no waiting for the backstop")
			assert.Equal(env.t, 1, env.adapter.Stats().ItemsWithoutUpdate, "not cumulative per read")
		}},
	}
}

func deltaFaultRows() []deltaRow {
	return []deltaRow{
		{name: "restart does a full read and serves the same content", run: func(env deltaCase) {
			env.seed()
			before, _ := env.get()
			reads := env.store.Reads()

			env.adapter.Restart()

			after, _ := env.get()
			assert.Equal(env.t, before, after)
			assert.GreaterOrEqual(env.t, env.store.Reads()-reads, deltaSeedSize, "every item was read again")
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

			assert.Equal(env.t, 1, env.adapter.Stats().ItemsWithoutUpdate)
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
		{name: "a failed full read is tried again at the next pass", run: func(env deltaCase) {
			env.seed()
			env.fullDue()
			env.adapter.FailNextRead()

			_, _, err := env.adapter.Get(env.t.Context())
			require.Error(env.t, err)

			env.get()
			assert.Equal(env.t, deltaSecondRev, env.adapter.Stats().FullPasses)
			assert.Equal(env.t, deltaset.ReasonBackstop, env.adapter.Stats().LastFullReason)
		}},
		{name: "a panic in the store read leaves the previous content served", run: func(env deltaCase) {
			panicker, ok := env.adapter.(ReadPanicker)
			if !ok {
				env.t.Skip("the adapter does not implement ReadPanicker")
			}

			env.seed()
			env.store.Put("a", "a2", deltaLater, 0)
			panicker.PanicNextRead()

			assert.Panics(env.t, func() { _, _, _ = env.adapter.Get(env.t.Context()) })

			flags, _ := env.get()
			assert.Equal(env.t, "a2", flags["a"], "the pass after the panic is not stuck")
			assert.Equal(env.t, "b-def", flags["b"])
		}},
	}
}

func deltaCountRows() []deltaRow {
	return []deltaRow{
		{name: "two files are independent: one failing does not stall the other", run: func(env deltaCase) {
			second, ok := env.adapter.(SecondFile)
			if !ok {
				env.t.Skip("the adapter does not implement SecondFile")
			}

			other := second.SecondFile()
			otherCase := deltaCase{t: env.t, store: other.Store, adapter: other.Adapter}

			env.seed()
			otherCase.seed()

			env.store.Put("a", "a2", deltaLater, 0)
			other.Store.Put("a", "other-a2", deltaLater, 0)
			other.Adapter.FailNextRead()

			_, _, err := other.Adapter.Get(env.t.Context())
			require.Error(env.t, err)

			flags, _ := env.get()
			assert.Equal(env.t, "a2", flags["a"], "the first file moves on")

			flags, _ = otherCase.get()
			assert.Equal(env.t, "other-a2", flags["a"], "the second recovers by itself")
		}},
		{name: "constant count offset costs one full read and a later hard delete is seen", run: func(env deltaCase) {
			skewer, ok := env.store.(CountSkewer)
			if !ok || env.adapter.Mode() != deltaset.CountMode {
				env.t.Skip("needs a count mode adapter over a CountSkewer store")
			}

			env.seed()
			skewer.SkewCount(deltaSkew)

			env.store.Put("a", "a1", deltaLater+deltaMinute, 0)
			env.get() // the mismatch costs one full read, which records the offset

			fulls := env.adapter.Stats().FullPasses

			for i := range deltaLoopPass {
				step := i + deltaSkew
				env.store.Put("a", fmt.Sprintf("a%d", step), deltaLater+int64(step)*deltaMinute, 0)
				flags, _ := env.get()
				require.Equal(env.t, fmt.Sprintf("a%d", step), flags["a"])
			}

			st := env.adapter.Stats()
			assert.Equal(env.t, fulls, st.FullPasses, "no further full read")
			assert.True(env.t, st.Unreconciled)
			assert.Equal(env.t, deltaSkew, st.CountOffset)

			env.store.HardDelete("b")

			flags, _ := env.get()
			assert.NotContains(env.t, flags, "b", "the offset hides nothing")
		}},
	}
}

func deltaRows() []deltaRow {
	return slices.Concat(deltaReadRows(), deltaDeleteRows(), deltaAuthorityRows(), deltaFaultRows(), deltaCountRows())
}
