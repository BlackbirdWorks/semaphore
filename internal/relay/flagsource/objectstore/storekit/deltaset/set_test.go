package deltaset_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// elapsed is an injected elapsed source the test advances.
type elapsed struct {
	now time.Duration
	mu  sync.Mutex
}

func (e *elapsed) read() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.now
}

func (e *elapsed) advance(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.now += d
}

func newSet(t *testing.T, mode deltaset.Mode) (*deltaset.Set, *elapsed) {
	t.Helper()

	clk := &elapsed{}
	set, err := deltaset.New(deltaset.Config{Mode: mode, Elapsed: clk.read})
	require.NoError(t, err)

	return set, clk
}

func item(key string, updated, rev int64, def string) deltaset.Item {
	return deltaset.Item{Key: key, Updated: updated, Rev: rev, Definition: []byte(def)}
}

func defs(set *deltaset.Set) map[string]string {
	out := map[string]string{}
	for _, it := range set.Live() {
		out[it.Key] = string(it.Definition)
	}

	return out
}

const minute = int64(60_000)

func TestSet_Plan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantReason deltaset.Reason
		mode       deltaset.Mode
		advance    time.Duration
		wantSince  int64
		mismatch   bool
		wantFull   bool
	}{
		{name: "delta after a full read", mode: deltaset.CountMode, wantSince: 100*minute - 2*minute},
		{
			name: "mismatch forces a full read", mode: deltaset.CountMode, mismatch: true, wantFull: true,
			wantReason: deltaset.ReasonMismatch,
		},
		{
			name: "backstop", mode: deltaset.CountMode, advance: time.Hour, wantFull: true,
			wantReason: deltaset.ReasonBackstop,
		},
		{
			name:      "count mode has no reconcile",
			mode:      deltaset.CountMode,
			advance:   30 * time.Minute,
			wantSince: 98 * minute,
		},
		{
			name: "tombstone reconcile", mode: deltaset.TombstoneMode, advance: 10 * time.Minute, wantFull: true,
			wantReason: deltaset.ReasonReconcile,
		},
		{
			name:      "tombstone before reconcile",
			mode:      deltaset.TombstoneMode,
			advance:   9 * time.Minute,
			wantSince: 98 * minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, clk := newSet(t, tt.mode)
			assert.Equal(t, deltaset.Plan{Full: true, Reason: deltaset.ReasonFirst}, set.Plan())

			set.Full([]deltaset.Item{item("a", 100*minute, 0, `{}`)}, deltaset.NoCount)

			if tt.mismatch {
				assert.Equal(t, deltaset.NeedFull, set.Delta(nil, 7))
			}

			clk.advance(tt.advance)

			got := set.Plan()
			assert.Equal(t, tt.wantFull, got.Full)
			assert.Equal(t, tt.wantReason, got.Reason)
			assert.Equal(t, tt.wantSince, got.Since)
		})
	}
}

func TestSet_PlanSinceFloor(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full([]deltaset.Item{item("a", 5, 0, `{}`)}, deltaset.NoCount)

	assert.Equal(t, deltaset.Plan{}, set.Plan(), "high water below the overlap floors at zero")
}

func TestSet_ApplyRule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantDef     string
		first       deltaset.Item
		second      deltaset.Item
		wantApplied int
	}{
		{
			name:        "newer wins",
			first:       item("k", 10, 0, "old"),
			second:      item("k", 20, 0, "new"),
			wantDef:     "new",
			wantApplied: 2,
		},
		{
			name:        "older ignored",
			first:       item("k", 20, 0, "new"),
			second:      item("k", 10, 0, "old"),
			wantDef:     "new",
			wantApplied: 1,
		},
		{
			name:        "same time greater rev wins",
			first:       item("k", 10, 1, "one"),
			second:      item("k", 10, 2, "two"),
			wantDef:     "two",
			wantApplied: 2,
		},
		{
			name:        "same time lower rev ignored",
			first:       item("k", 10, 2, "two"),
			second:      item("k", 10, 1, "one"),
			wantDef:     "two",
			wantApplied: 1,
		},
		{
			name:        "identical version is no change",
			first:       item("k", 10, 1, "one"),
			second:      item("k", 10, 1, "other"),
			wantDef:     "one",
			wantApplied: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, _ := newSet(t, deltaset.TombstoneMode)
			set.Full([]deltaset.Item{tt.first}, deltaset.NoCount)
			require.Equal(t, deltaset.Committed, set.Delta([]deltaset.Item{tt.second}, deltaset.NoCount))

			assert.Equal(t, map[string]string{"k": tt.wantDef}, defs(set))
			assert.Equal(t, tt.wantApplied, set.Stats().ItemsApplied)
		})
	}
}

func TestSet_Full(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full(
		[]deltaset.Item{item("a", 10, 0, "a1"), item("b", 50, 0, "b1"), item("gone", 10, 0, "x")},
		deltaset.NoCount,
	)
	set.Full([]deltaset.Item{
		item("a", 30, 0, "a2"), item("b", 20, 0, "stale"), item("b", 10, 0, "older"), item("c", 5, 0, "c1"),
		{Key: "t", Updated: 40, Deleted: true},
	}, deltaset.NoCount)

	assert.Equal(
		t,
		map[string]string{"a": "a2", "b": "b1", "c": "c1"},
		defs(set),
		"authoritative key set, greater version kept",
	)

	st := set.Stats()
	assert.Equal(t, 2, st.FullPasses)
	assert.Equal(t, 1, st.TombstonesApplied)
	assert.Equal(t, int64(50), st.HighWater)

	// the tombstone held from the full read refuses an older item for the key.
	require.Equal(t, deltaset.Committed, set.Delta([]deltaset.Item{item("t", 39, 0, "late")}, deltaset.NoCount))
	assert.NotContains(t, defs(set), "t")
}

func TestSet_DeltaCountMode(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	assert.Equal(t, deltaset.NeedFull, set.Delta(nil, 0), "no baseline")
	assert.Equal(t, deltaset.ReasonFirst, set.Plan().Reason)

	set.Full([]deltaset.Item{item("a", 10, 0, "a"), item("b", 10, 0, "b")}, 2)

	assert.Equal(t, deltaset.NeedFull, set.Delta(nil, 1), "a hard delete shows in the count")
	assert.Len(t, defs(set), 2, "the old state is kept")
	assert.Equal(t, 1, set.Stats().CountMismatches)

	set.Full([]deltaset.Item{item("a", 10, 0, "a")}, 1)
	assert.Equal(t, deltaset.Committed, set.Delta([]deltaset.Item{item("c", 20, 0, "c")}, 2))
	assert.Equal(t, deltaset.NeedFull, set.Delta(nil, deltaset.NoCount), "count mode needs a count")

	st := set.Stats()
	assert.Equal(t, 2, st.FullPasses)
	assert.Equal(t, 1, st.DeltaPasses)
	assert.False(t, st.Unreconciled)
	assert.Equal(t, time.UnixMilli(20).UTC(), set.Modified())
}

func TestSet_PersistentMismatchBacksOff(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	// the store says 5, its contents hold 2: every pass disagrees.
	fulls := 0
	pass := func() {
		plan := set.Plan()
		if plan.Full {
			fulls++

			set.Full([]deltaset.Item{item("a", 10, 0, "a"), item("b", 10, 0, "b")}, 5)

			return
		}

		if set.Delta(nil, 5) == deltaset.NeedFull {
			fulls++

			set.Full([]deltaset.Item{item("a", 10, 0, "a"), item("b", 10, 0, "b")}, 5)
		}
	}

	const passes = 200
	for range passes {
		pass()
	}

	st := set.Stats()
	assert.True(t, st.Unreconciled)
	assert.Positive(t, st.PersistentMismatches)
	assert.Positive(t, st.SuppressedMismatches)
	assert.Less(t, fulls, passes/4, "the full reads back off instead of repeating every pass")
	assert.Len(t, defs(set), 2, "the content is still served")

	// once the store agrees with itself again, the flag clears.
	set.Full([]deltaset.Item{item("a", 10, 0, "a"), item("b", 10, 0, "b")}, 2)
	assert.False(t, set.Stats().Unreconciled)
}

func TestSet_ItemsWithoutUpdate(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full([]deltaset.Item{item("a", 0, 0, "a"), item("b", 5, 0, "b"), {Key: "t", Deleted: true}}, deltaset.NoCount)

	assert.Equal(t, 1, set.Stats().ItemsWithoutUpdate)
	assert.Equal(t, int64(5), set.Stats().HighWater)
}

func TestSet_Modified(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	assert.True(t, set.Modified().IsZero())

	set.Full([]deltaset.Item{item("a", 1_700_000_000_123, 0, "a")}, deltaset.NoCount)
	assert.Equal(t, time.UnixMilli(1_700_000_000_123).UTC(), set.Modified())
	assert.Equal(t, time.UTC, set.Modified().Location())

	set.Reset()
	assert.True(t, set.Modified().IsZero())
	assert.Empty(t, set.Live())
	assert.Equal(t, deltaset.ReasonFirst, set.Plan().Reason)
}

func TestSet_Concurrent(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full([]deltaset.Item{item("a", 1, 0, "a")}, deltaset.NoCount)

	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			for range 50 {
				_ = set.Stats()
				_ = set.Live()
				_ = set.Modified()
				_ = set.Plan()
			}
		})
	}

	for i := range int64(50) {
		set.Delta([]deltaset.Item{item("a", i+2, 0, "a")}, deltaset.NoCount)
	}

	wg.Wait()
	assert.Equal(t, 50, set.Stats().DeltaPasses)
}
