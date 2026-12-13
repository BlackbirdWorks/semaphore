package deltaset_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// TestSet_Delta_Offset is the table of the offset rule: a delta commits when the store count less the live items after
// the delta equals the offset of the last full read.
func TestSet_Delta_Offset(t *testing.T) {
	t.Parallel()

	two := []deltaset.Item{item("a", minute, 0, "a"), item("b", minute, 0, "b")}

	tests := []struct {
		name           string
		delta          deltaset.Read
		fullCount      int
		wantOutcome    deltaset.Outcome
		wantOffset     int
		wantMismatches int
	}{
		{name: "healthy, nothing changed", fullCount: 2, delta: counted(2), wantOutcome: deltaset.Committed},
		{
			name: "healthy, an insert", fullCount: 2, wantOutcome: deltaset.Committed,
			delta: counted(3, item("c", 2*minute, 0, "c")),
		},
		{name: "healthy, a hard delete", fullCount: 2, delta: counted(1), wantOutcome: deltaset.NeedFull,
			wantMismatches: 1},
		{name: "healthy, a hard delete with an insert the delta missed hides (the backstop heals it)", fullCount: 2,
			wantOutcome: deltaset.Committed, delta: counted(2)},
		{name: "healthy, a tombstone applied as a delete", fullCount: 2, wantOutcome: deltaset.Committed,
			delta: counted(1, tomb("b", 2*minute))},
		{name: "constant offset, nothing changed", fullCount: 3, delta: counted(3), wantOutcome: deltaset.Committed,
			wantOffset: 1},
		{
			name: "constant offset, an insert", fullCount: 3, wantOutcome: deltaset.Committed, wantOffset: 1,
			delta: counted(4, item("c", 2*minute, 0, "c")),
		},
		{name: "constant offset, a hard delete is still seen", fullCount: 3, delta: counted(2),
			wantOutcome: deltaset.NeedFull, wantOffset: 1, wantMismatches: 1},
		{name: "constant offset, the count fell back to truth", fullCount: 3, delta: counted(2),
			wantOutcome: deltaset.NeedFull, wantOffset: 1, wantMismatches: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, _ := newSet(t, deltaset.CountMode)
			set.Full(counted(tt.fullCount, two...))
			require.Equal(t, tt.wantOffset, set.Stats().CountOffset)
			assert.Equal(t, tt.wantOffset != 0, set.Stats().Unreconciled)

			res := set.Delta(tt.delta)
			assert.Equal(t, tt.wantOutcome, res.Outcome)
			assert.Equal(t, tt.wantMismatches, set.Stats().CountMismatches)

			if tt.wantOutcome == deltaset.NeedFull {
				assert.Equal(t, deltaset.ReasonMismatch, set.Plan().Reason)
				assert.Equal(t, 0, set.Stats().DeltaPasses)
				assert.Equal(t, map[string]string{"a": "a", "b": "b"}, defs(set), "nothing applied")
			}
		})
	}
}

func TestSet_Offset_HardDeleteWithConstantOffsetCostsOneFull(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	set.Full(counted(3, item("a", minute, 0, "a"), item("b", minute, 0, "b")))

	for i := range 5 {
		require.Equal(t, deltaset.Committed, set.Delta(counted(3, item("a", int64(2+i)*minute, 0, "a"))).Outcome)
	}

	assert.Equal(t, 1, set.Stats().FullPasses, "a constant offset costs the first full read only")

	require.Equal(t, deltaset.NeedFull, set.Delta(counted(2)).Outcome)
	set.Full(counted(2, item("a", 6*minute, 0, "a")))
	assert.Equal(t, 1, set.Stats().CountOffset)
	assert.Equal(t, 0, set.Stats().PersistentMismatches, "the offset is the same after the delete")
	assert.Equal(t, deltaset.ReasonNone, set.Plan().Reason)
}

// TestSet_Offset_RacingCounts: the offset changes at every full read, so the full reads are spaced out; the spacing
// saturates and does not wrap beyond 64 reads in a row.
func TestSet_Offset_RacingCounts(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	set.Full(counted(1, item("a", minute, 0, "a")))

	const rounds = 200

	maxRun := 0

	for round := 1; round <= rounds; round++ {
		set.Full(counted(1+round, item("a", minute, 0, "a")))

		// every delta shows a count that differs from the offset
		run := 0

		for set.Delta(counted(1+round+7)).Outcome == deltaset.Committed {
			run++

			require.Less(t, run, 1000)
		}

		maxRun = max(maxRun, run)
	}

	st := set.Stats()
	assert.Equal(t, rounds, st.PersistentMismatches)
	assert.Equal(t, 64, maxRun, "the spacing is capped at 64 passes")
	assert.Positive(t, st.SuppressedMismatches)
}

func TestSet_Offset_OneRacyCountCostsNothing(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	set.Full(counted(1, item("a", minute, 0, "a")))
	set.Full(counted(2, item("a", minute, 0, "a"))) // one racy count: offset 0 then 1
	assert.Equal(t, deltaset.NeedFull, set.Delta(counted(5)).Outcome, "a real mismatch is acted on at once")
}

func TestSet_Offset_MatchingDeltaClearsTheSpacing(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	held := item("a", minute, 0, "a")
	set.Full(counted(1, held))
	set.Full(counted(2, held))
	set.Full(counted(3, held)) // two changes in a row: one mismatching delta is tolerated

	require.Equal(t, deltaset.Committed, set.Delta(counted(3)).Outcome, "matches the offset 2")
	assert.Equal(t, deltaset.NeedFull, set.Delta(counted(9)).Outcome, "the match cleared the tolerance")

	set.Full(counted(3, held))
	assert.Equal(t, deltaset.NeedFull, set.Delta(counted(9)).Outcome, "and the flaps started again from zero")
}

func TestSet_Offset_SpacingGrowsAndFullRestoresIt(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	held := item("a", minute, 0, "a")
	set.Full(counted(1, held))

	runs := make([]int, 0, 4)

	for i := 2; i < 6; i++ {
		set.Full(counted(i, held))

		run := 0
		for set.Delta(counted(100)).Outcome == deltaset.Committed {
			run++
		}

		runs = append(runs, run)
	}

	assert.Equal(t, []int{0, 1, 2, 4}, runs)
}

func TestSet_Delta_NoCountModeNeverNeedsOne(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full(read(item("a", minute, 0, "a")))
	assert.Equal(t, deltaset.Committed, set.Delta(read(tomb("a", 2*minute))).Outcome)
	assert.Equal(t, 1, set.Stats().TombstonesApplied)
	assert.Equal(t, 1, set.Stats().HeldTombstones)
	assert.Empty(t, defs(set))
}

// TestSet_StoreNow is the poisoning scenario with numbers: a writer stores one update time a year ahead.
func TestSet_StoreNow(t *testing.T) {
	t.Parallel()

	const (
		year  = 365 * 24 * 60 * minute
		start = 1_000_000 * minute
	)

	tests := []struct {
		name            string
		withStoreNow    bool
		wantPassesToSee int
		wantFuture      int
		wantMark        int64
	}{
		{name: "without the store time the mark is poisoned", wantPassesToSee: 0, wantMark: start + year},
		{name: "with the store time it is not", withStoreNow: true, wantPassesToSee: 1, wantFuture: 1,
			wantMark: start},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, clk := newSet(t, deltaset.CountMode)
			readFor := func(storeNow int64, count int, items ...deltaset.Item) deltaset.Read {
				return deltaset.Read{Items: items, Count: count, HasCount: true, Authority: deltaset.Primary,
					StoreNow: storeNow, HasStoreNow: tt.withStoreNow}
			}

			set.Full(readFor(start, 2, item("a", start, 0, "a1"), item("b", start, 0, "b1")))
			require.Equal(t, deltaset.Committed,
				set.Delta(readFor(start+minute, 2, item("b", start+year, 0, "b2"))).Outcome)
			assert.Equal(t, tt.wantMark, set.Stats().HighWater)
			assert.Equal(t, tt.wantFuture, set.Stats().FutureItems)

			// the writer updates a three minutes later, with a sane update time
			update := item("a", start+3*minute, 0, "a2")
			seen := 0

			for pass := 1; pass <= 5; pass++ {
				plan := set.Plan()
				require.False(t, plan.Full)

				var items []deltaset.Item
				if update.Updated >= plan.Since {
					items = append(items, update)
				}

				set.Delta(readFor(start+3*minute, 2, items...))

				if defs(set)["a"] == "a2" && seen == 0 {
					seen = pass
				}
			}

			assert.Equal(t, tt.wantPassesToSee, seen, "passes until the update is visible (0: not within 5)")

			// the next full read serves it either way
			clk.advance(deltaset.DefaultBackstopEvery)
			require.True(t, set.Plan().Full)
			set.Full(readFor(start+3*minute, 2, update, item("b", start+year, 0, "b2")))
			assert.Equal(t, "a2", defs(set)["a"])
		})
	}
}

func TestSet_Full_FailedFullIsPlannedAgain(t *testing.T) {
	t.Parallel()

	set, clk := newSet(t, deltaset.CountMode)
	set.Full(counted(0))
	clk.advance(deltaset.DefaultBackstopEvery)

	for range 3 {
		assert.Equal(t, deltaset.ReasonBackstop, set.Plan().Reason, "no Full call: planned again")
		clk.advance(time.Minute)
	}
}

func TestSet_Delta_MismatchAppliesNothing(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	set.Full(counted(1, item("a", minute, 0, "a1")))

	res := set.Delta(counted(9, item("a", 2*minute, 0, "a2"), item("b", 2*minute, 0, "b1")))
	require.Equal(t, deltaset.NeedFull, res.Outcome)
	assert.False(t, res.Changed)
	assert.Equal(t, map[string]string{"a": "a1"}, defs(set), "the held state is as it was")
	assert.Equal(t, minute, set.Stats().HighWater, "the mark did not move")
	assert.Equal(t, 1, set.Stats().ItemsApplied)
}

func TestSet_NoCount(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	held := item("a", minute, 0, "a")
	set.Full(counted(1, held))

	res := set.Delta(read())
	require.Equal(t, deltaset.NeedFull, res.Outcome)
	assert.True(t, res.Transitions.NoCountEntered, "the only transition a NeedFull carries")
	assert.Equal(t, 1, set.Stats().PassesWithoutCount)
	assert.True(t, set.Stats().CountMissing)
	assert.Zero(t, set.Stats().CountMismatches, "not a mismatch")
	assert.Equal(t, map[string]string{"a": "a"}, defs(set), "nothing applied")

	plan := set.Plan()
	assert.True(t, plan.Full)
	assert.Equal(t, deltaset.ReasonNoCount, plan.Reason)

	res = set.Full(read(held))
	assert.False(t, res.Transitions.NoCountEntered, "a state, not an event per read")
	assert.Equal(t, 2, set.Stats().PassesWithoutCount)
	assert.Equal(t, deltaset.ReasonNoCount, set.Stats().LastFullReason)

	for range 3 {
		assert.Equal(t, deltaset.ReasonNoCount, set.Plan().Reason, "no delta is planned while the count is missing")
	}

	res = set.Full(counted(1, held))
	assert.True(t, res.Transitions.NoCountLeft)
	assert.False(t, set.Stats().CountMissing)
	assert.Equal(t, 2, set.Stats().PassesWithoutCount, "cumulative")
	assert.Equal(t, deltaset.ReasonNone, set.Plan().Reason)
}

func TestSet_NoCount_FullOnlyEntersTheState(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)

	res := set.Full(read(item("a", minute, 0, "a")))
	assert.True(t, res.Transitions.NoCountEntered)
	assert.Equal(t, deltaset.ReasonNoCount, set.Plan().Reason)
}

func TestSet_NoCount_TombstoneModeNeverNeedsOne(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full(read(item("a", minute, 0, "a")))
	set.Delta(read())

	assert.Zero(t, set.Stats().PassesWithoutCount)
	assert.False(t, set.Stats().CountMissing)
	assert.Equal(t, deltaset.ReasonNone, set.Plan().Reason)
}

func TestSet_Spacing_Transitions(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	held := item("a", minute, 0, "a")

	assert.False(t, set.Full(counted(1, held)).Transitions.SpacingStarted)
	assert.False(t, set.Full(counted(2, held)).Transitions.SpacingStarted, "one racy count costs nothing")

	res := set.Full(counted(3, held))
	assert.True(t, res.Transitions.SpacingStarted, "the offset changed twice in a row")
	assert.True(t, set.Stats().Spaced)

	res = set.Delta(counted(3))
	assert.True(t, res.Transitions.SpacingEnded, "a delta that matches the offset ends it")
	assert.False(t, set.Stats().Spaced)

	set.Full(counted(4, held))
	set.Full(counted(5, held))
	assert.True(t, set.Stats().Spaced)
	assert.True(t, set.Full(counted(5, held)).Transitions.SpacingEnded, "so does a full read with the same offset")
}

func TestSet_StoreNowSupplied(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	held := item("a", minute, 0, "a")

	res := set.Full(deltaset.Read{
		Items: []deltaset.Item{
			held,
		},
		Count:       1,
		HasCount:    true,
		StoreNow:    minute,
		HasStoreNow: true,
		Authority:   deltaset.Primary,
	})
	assert.True(t, set.Stats().StoreNowSupplied)
	assert.False(t, res.Transitions.StoreNowLost)

	res = set.Delta(counted(1))
	assert.True(t, res.Transitions.StoreNowLost, "a pass of a set that had the store time arrives without it")
	assert.False(t, set.Stats().StoreNowSupplied)

	res = set.Delta(counted(1))
	assert.False(t, res.Transitions.StoreNowLost, "once")

	fresh, _ := newSet(t, deltaset.CountMode)
	assert.False(t, fresh.Full(counted(1, held)).Transitions.StoreNowLost, "a set that never had it loses nothing")
	assert.False(t, fresh.Stats().StoreNowSupplied)
}

func TestSet_Delta_HeldFutureVersionIsReplaced(t *testing.T) {
	t.Parallel()

	const year = 365 * 24 * 60 * minute

	tests := []struct {
		name       string
		wantDef    string
		change     deltaset.Item
		wantFuture int
		storeNow   bool
	}{
		{name: "a writer's correction with a sane update time replaces it", storeNow: true,
			change: item("a", 5*minute, 0, "fixed"), wantDef: "fixed"},
		{name: "a correction within the overlap of the store time replaces it", storeNow: true,
			change: item("a", 11*minute, 0, "fixed"), wantDef: "fixed"},
		{name: "a lower but still future update time does not", storeNow: true,
			change: item("a", 2*year, 0, "other"), wantDef: "poison", wantFuture: 1},
		{name: "without the store time the older item is refused", change: item("a", 5*minute, 0, "fixed"),
			wantDef: "poison"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, _ := newSet(t, deltaset.CountMode)
			set.Full(counted(1, item("a", 3*year, 0, "poison")))

			res := set.Delta(deltaset.Read{Items: []deltaset.Item{tt.change}, Count: 1, HasCount: true,
				StoreNow: 10 * minute, HasStoreNow: tt.storeNow})
			require.Equal(t, deltaset.Committed, res.Outcome)
			assert.Equal(t, map[string]string{"a": tt.wantDef}, defs(set))
			assert.Equal(t, tt.wantFuture, res.FutureItems)
		})
	}
}

// TestSet_Full_Inconsistent: a full read whose keys disagree with its members records its offset (the deltas keep it)
// but is no change of the offset that spaces the full reads out: a disagreement that comes and goes costs nothing,
// and a real hard delete after it is acted on at once.
func TestSet_Full_Inconsistent(t *testing.T) {
	t.Parallel()

	held := item("a", minute, 0, "a")

	tests := []struct {
		name         string
		inconsistent map[int]bool
		// reads are the counts of the full reads in turn; the ones in inconsistent disagree with their members.
		reads []int
		// wantOffset is the offset after the last read.
		wantOffset       int
		wantPersistent   int
		wantSpaced       bool
		wantUnreconciled bool
		wantDeleteSeen   bool
	}{
		{
			name:  "no disagreement: two changes in a row space the reads out",
			reads: []int{1, 2, 1}, wantOffset: 0, wantPersistent: 2, wantSpaced: true,
		},
		{
			name:  "a disagreement that comes and goes",
			reads: []int{1, 2, 1}, inconsistent: map[int]bool{1: true},
			wantOffset: 0, wantPersistent: 0, wantDeleteSeen: true,
		},
		{
			name:  "a disagreement that stays keeps its offset",
			reads: []int{1, 2, 2, 2}, inconsistent: map[int]bool{1: true, 2: true, 3: true},
			wantOffset: 1, wantUnreconciled: true, wantDeleteSeen: true,
		},
		{
			name:  "a change after a disagreement is a change",
			reads: []int{1, 2, 3}, inconsistent: map[int]bool{1: true},
			wantOffset: 2, wantPersistent: 1, wantUnreconciled: true, wantDeleteSeen: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, _ := newSet(t, deltaset.CountMode)

			for i, count := range tt.reads {
				read := counted(count, held)
				read.Inconsistent = tt.inconsistent[i]
				set.Full(read)
			}

			st := set.Stats()
			assert.Equal(t, tt.wantOffset, st.CountOffset)
			assert.Equal(t, tt.wantPersistent, st.PersistentMismatches)
			assert.Equal(t, tt.wantSpaced, st.Spaced)
			assert.Equal(t, tt.wantUnreconciled, st.Unreconciled)

			// a delta that shows a count other than the offset: a real delete, seen unless the reads are spaced out
			res := set.Delta(counted(tt.wantOffset + 7))
			assert.Equal(t, tt.wantDeleteSeen, res.Outcome == deltaset.NeedFull)
		})
	}
}

// TestSet_Full_Rereads counts the reads of a full read made again.
func TestSet_Full_Rereads(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		attempts     []int
		wantRereads  int
		wantFullRead int
	}{
		{name: "an adapter that says nothing", attempts: []int{0, 0}, wantFullRead: 2},
		{name: "one attempt each", attempts: []int{1, 1}, wantFullRead: 2},
		{name: "reads again", attempts: []int{3, 1, 2}, wantRereads: 3, wantFullRead: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, _ := newSet(t, deltaset.CountMode)

			for _, attempts := range tt.attempts {
				read := counted(1, item("a", minute, 0, "a"))
				read.Attempts = attempts
				set.Full(read)
			}

			assert.Equal(t, tt.wantRereads, set.Stats().FullRereads)
			assert.Equal(t, tt.wantFullRead, set.Stats().FullPasses)
		})
	}
}
