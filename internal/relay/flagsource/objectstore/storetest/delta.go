package storetest

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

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
	// Tombstone, SkewCount and SetStoreNow are the optional capabilities: embed [NoStoreCapabilities] for the ones
	// the store cannot do. A row that needs one the store lacks is skipped.
	Tombstone(key string, updated int64) bool
	SkewCount(n int) bool
	SetStoreNow(ms int64) bool
	// PutUnreadable writes an item for the key that the adapter finds but cannot read (a definition in a form it cannot
	// turn into JSON), with an update time.
	PutUnreadable(key string, updated int64) bool
}

// NoStoreCapabilities is embedded by a [DeltaStore] to say it has none of the optional capabilities; it overrides
// the methods it can do. Each method returns whether the store did the thing.
type NoStoreCapabilities struct{}

// NoAdapterCapabilities is embedded by a [DeltaAdapter] to say it has none of the optional capabilities.
type NoAdapterCapabilities struct{}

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
	// PanicNextRead and SecondFile are the optional capabilities: embed [NoAdapterCapabilities] for the ones the
	// adapter lacks.
	PanicNextRead() bool
	SecondFile() (DeltaFixture, bool)
}

// DeltaFactory makes a fresh fixture over empty data.
type DeltaFactory func(t *testing.T) DeltaFixture

// DeltaOption changes how [RunDeltaContract] runs.
type DeltaOption func(*deltaConfig)

// deltaConfig is the configuration of a run: [RunDeltaContract] starts from the defaults.
type deltaConfig struct {
	earlyFullReason  string
	noStoreNowReason string
	requireStoreNow  bool
	synctest         bool
}

// deltaCase is one row's view of its fixture.
type deltaCase struct {
	t       *testing.T
	store   DeltaStore
	adapter DeltaAdapter
	config  *deltaConfig
}

type deltaRow struct {
	run  func(c deltaCase)
	name string
}

// Tombstone marks the item deleted with an update time, for a store that has delete markers (tombstone mode
// adapters).
func (NoStoreCapabilities) Tombstone(string, int64) bool { return false }

// SkewCount makes the count the store gives differ from the number of live items by n, for a store whose count can
// differ from its items (a separate index or counter, as a Valkey sorted set has; a SQL or document store that counts
// its own rows cannot).
func (NoStoreCapabilities) SkewCount(int) bool { return false }

// SetStoreNow sets the time of the store, in UTC milliseconds, for a store whose adapter reads the time of the store
// with each pass (a database server clock) and gives it to the set.
func (NoStoreCapabilities) SetStoreNow(int64) bool { return false }

// PutUnreadable writes an item the adapter cannot read, for a store that can hold such an item.
func (NoStoreCapabilities) PutUnreadable(string, int64) bool { return false }

// PanicNextRead makes the next [DeltaAdapter.Get] panic while it reads, and reports whether it can.
func (NoAdapterCapabilities) PanicNextRead() bool { return false }

// SecondFile is a fixture over another file of the SAME adapter instance (its own data and read faults), and reports
// whether the adapter serves more than one file.
func (NoAdapterCapabilities) SecondFile() (DeltaFixture, bool) { return DeltaFixture{}, false }

// WithoutStoreNow is the explicit opt-out of the rule that an adapter supplies the time of its store
// ([deltaset.Read].StoreNow): for an adapter whose store has no clock at all. The reason is required and is what the
// reader of the adapter's tests sees; an adapter that can read a store clock (PostgreSQL `clock_timestamp()`, MongoDB
// `$$NOW`, Redis and Valkey `TIME`, DynamoDB the `Date` header) never uses it.
func WithoutStoreNow(reason string) DeltaOption {
	return func(c *deltaConfig) {
		c.requireStoreNow = false
		c.noStoreNowReason = reason
	}
}

// WithEarlyFullRead is for an adapter whose statement tells, before the delta is applied, that a document has no
// update time: it reads in full in the same pass and applies no delta, so no count disagreement is counted. The reason
// is required. The row then asserts the full read, not a mismatch.
func WithEarlyFullRead(reason string) DeltaOption {
	return func(c *deltaConfig) { c.earlyFullReason = reason }
}

// WithSynctest runs each contract row inside a [testing/synctest.Test] bubble, for fixtures backed by an in-memory
// transport with no real sockets.
func WithSynctest() DeltaOption {
	return func(c *deltaConfig) { c.synctest = true }
}

// RunDeltaContract runs the rows every incremental adapter must pass, in the mode the adapter reports. A row that a
// mode makes meaningless, or that needs an optional interface the fixture lacks, skips with the reason in the skip.
// The store clock is not optional: a fixture whose store cannot set it (SetStoreNow) or whose adapter does not give it
// to the set fails the "supplies the store clock" row, unless the run has [WithoutStoreNow] with a reason.
func RunDeltaContract(t *testing.T, factory DeltaFactory, opts ...DeltaOption) {
	t.Helper()

	config := deltaConfig{requireStoreNow: true}
	for _, opt := range opts {
		opt(&config)
	}

	for _, row := range deltaRows() {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			run := func(t *testing.T) {
				t.Helper()

				fixture := factory(t)
				row.run(deltaCase{t: t, store: fixture.Store, adapter: fixture.Adapter, config: &config})
			}

			if config.synctest {
				// a skip inside the bubble ends the bubble's own T only: the row would show as passed
				var skipped bool

				synctest.Test(t, func(bt *testing.T) {
					defer func() { skipped = bt.Skipped() }()

					run(bt)
				})

				if skipped {
					t.SkipNow()
				}

				return
			}

			run(t)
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

	if c.adapter.Mode() == deltaset.TombstoneMode && c.store.Tombstone(key, updated) {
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
			env.recent()
			env.store.Put("a", "a2", deltaLater, 0)
			flags, _ := env.get()
			require.Equal(env.t, "a2", flags["a"])

			env.store.Put("a", "a3", deltaLater, 0)

			flags, notModified := env.get()
			assert.False(env.t, notModified)
			assert.Equal(env.t, "a3", flags["a"])
		}},
		{name: "a live item written over a tombstone at the same update time with a higher revision is served",
			run: func(env deltaCase) {
				env.seed()
				env.recent()

				if !env.store.Tombstone("b", deltaLater) {
					env.t.Skip("the store has no delete markers (Tombstone)")
				}

				flags, _ := env.get()
				require.NotContains(env.t, flags, "b")

				env.store.Put("b", "b-again", deltaLater, 1)

				flags, notModified := env.get()
				assert.False(env.t, notModified)
				assert.Equal(env.t, "b-again", flags["b"])
			}},
	}
}

// recent puts the clock of the store at the update time of the newest seed item (when the store has a clock): a write
// at that update time is recent, inside the overlap, so that an adapter that skips items it holds already (older than
// the overlap) still reads it.
func (c deltaCase) recent() { c.store.SetStoreNow(deltaLater) }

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

			if !env.store.Tombstone("b", deltaLater) {
				env.t.Skip("the store has no delete markers (Tombstone)")
			}

			flags, notModified := env.get()
			assert.False(env.t, notModified)
			assert.NotContains(env.t, flags, "b")
			assert.Equal(env.t, 1, env.adapter.Stats().TombstonesApplied)
		}},
		{name: "same timestamp write after the high water mark is picked up", run: func(env deltaCase) {
			env.seed()
			env.recent()
			env.store.Put("a", "a2", deltaLater, 1)
			flags, _ := env.get()
			require.Equal(env.t, "a2", flags["a"])

			env.store.Put("a", "a3", deltaLater, deltaSecondRev)
			env.store.Put("n", "n-def", deltaLater, 0)

			flags, _ = env.get()
			assert.Equal(env.t, "n-def", flags["n"])
			assert.Equal(env.t, "a3", flags["a"], "the greater revision of one update time wins")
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
		{name: "the adapter supplies the store clock (required unless WithoutStoreNow gives a reason)",
			run: func(env deltaCase) {
				if !env.config.requireStoreNow {
					require.NotEmpty(env.t, env.config.noStoreNowReason, "WithoutStoreNow needs the reason")
					assert.False(env.t, env.store.SetStoreNow(deltaLater),
						"the adapter opted out but its store has a clock: supply it")

					return
				}

				require.True(env.t, env.store.SetStoreNow(deltaLater),
					"the store must give its time (SetStoreNow): an adapter MUST supply StoreNow, "+
						"or one far-future update time hides later updates at every cycle")
				env.seed()
				assert.True(env.t, env.adapter.Stats().StoreNowSupplied, "the adapter gave the store time to the set")
			}},
		{
			name: "a far-future update time: later updates are seen at once with a store clock, at the next full read without",
			run: func(env deltaCase) {
				env.seed()

				hasClock := env.store.SetStoreNow(deltaLater)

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
			},
		},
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

// deltaUnreadableRows are the rows of an item the adapter finds but cannot read.
func deltaUnreadableRows() []deltaRow {
	return []deltaRow{
		{name: "an unreadable newer item keeps the held definition, a readable newer one replaces it",
			run: func(env deltaCase) {
				env.seed()

				if !env.store.PutUnreadable("a", deltaLater+deltaMinute) {
					env.t.Skip("the store cannot hold an unreadable item (PutUnreadable)")
				}

				flags, _ := env.get()
				assert.Equal(env.t, "a-def", flags["a"], "the held definition stays")
				assert.Contains(env.t, flags, "b")

				env.store.Put("a", "a-fixed", deltaLater+2*deltaMinute, 0)

				flags, _ = env.get()
				assert.Equal(env.t, "a-fixed", flags["a"], "a readable newer item is served")
			}},
		{name: "an unreadable item on a cold start is absent and the rest is served", run: func(env deltaCase) {
			env.store.Put("b", "b-def", deltaBase, 0)

			if !env.store.PutUnreadable("a", deltaLater) {
				env.t.Skip("the store cannot hold an unreadable item (PutUnreadable)")
			}

			flags, _ := env.get()
			assert.Equal(env.t, map[string]string{"b": "b-def"}, flags)
		}},
		{name: "a full read keeps the held definition of an unreadable item", run: func(env deltaCase) {
			env.seed()

			if !env.store.PutUnreadable("a", deltaLater+deltaMinute) {
				env.t.Skip("the store cannot hold an unreadable item (PutUnreadable)")
			}

			env.fullDue()

			flags, _ := env.get()
			assert.Equal(env.t, "a-def", flags["a"], "not counted as deleted")
			assert.Len(env.t, flags, deltaSeedSize)
			assert.Equal(env.t, deltaSecondRev, env.adapter.Stats().FullPasses)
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

			fulls := env.adapter.Stats().FullPasses
			flags, _ := env.get()

			if env.adapter.Mode() == deltaset.CountMode {
				assert.Equal(env.t, "x-def", flags["x"], "the count caught the insert")

				if env.config.earlyFullReason != "" {
					assert.Equal(env.t, 0, env.adapter.Stats().CountMismatches, env.config.earlyFullReason)
					assert.Equal(env.t, fulls+1, env.adapter.Stats().FullPasses, "the same pass read in full")
				} else {
					assert.Equal(env.t, 1, env.adapter.Stats().CountMismatches)
				}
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
			env.seed()
			env.store.Put("a", "a2", deltaLater, 0)

			if !env.adapter.PanicNextRead() {
				env.t.Skip("the adapter cannot panic in a read (PanicNextRead)")
			}

			//nolint:errcheck // call is expected to panic before returning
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
			other, ok := env.adapter.SecondFile()
			if !ok {
				env.t.Skip("the adapter serves one file (SecondFile)")
			}

			otherCase := deltaCase{t: env.t, store: other.Store, adapter: other.Adapter, config: env.config}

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
			if env.adapter.Mode() != deltaset.CountMode {
				env.t.Skip("tombstone mode has no count to skew")
			}

			env.seed()

			if !env.store.SkewCount(deltaSkew) {
				env.t.Skip("the store cannot skew its count (SkewCount)")
			}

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
	return slices.Concat(
		deltaReadRows(),
		deltaDeleteRows(),
		deltaAuthorityRows(),
		deltaUnreadableRows(),
		deltaFaultRows(),
		deltaCountRows(),
	)
}
