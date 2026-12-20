package deltaset_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// held is what a set shows after a run of passes: the flags served, the mark and the lag state.
type held struct {
	live      map[string]string
	reason    deltaset.Reason
	mark      int64
	stale     int
	accepted  int
	lagging   bool
	enteredAt int
	leftAt    int
}

// pass is one read handed to a set: a full read or a delta, after the clock moved on.
type pass struct {
	read    deltaset.Read
	delta   bool
	primary bool
	advance time.Duration
}

// staleRow is one run of passes against a set and what it holds at the end.
type staleRow struct {
	name   string
	passes []pass
	want   held
	mode   deltaset.Mode
}

func full(items ...deltaset.Item) pass { return pass{read: read(items...)} }

// fromPrimary is a full read answered by the primary of the store.
func fromPrimary(items ...deltaset.Item) pass { return pass{read: read(items...), primary: true} }

// staleRows are the runs: state two is what the primary holds, state one an older replica of it (a is older, c has
// not arrived).
func staleRows() []staleRow {
	newA, itemB, itemC := item("a", 10*minute, 0, "a2"), item("b", 20*minute, 0, "b1"), item("c", 30*minute, 0, "c1")
	oldA := item("a", 5*minute, 0, "a1")
	two := map[string]string{"a": "a2", "b": "b1", "c": "c1"}
	one := map[string]string{"a": "a1", "b": "b1"}

	rows := append(make([]staleRow, 0, 32), []staleRow{
		{
			name:   "a full read from a replica behind a full read changes nothing and keeps the mark",
			mode:   deltaset.TombstoneMode,
			passes: []pass{full(newA, itemB, itemC), full(oldA, itemB)},
			want: held{
				live:      two,
				mark:      30 * minute,
				stale:     1,
				lagging:   true,
				enteredAt: 2,
				reason:    deltaset.ReasonLagging,
			},
		},
		{
			name:   "a full read behind a delta changes nothing and keeps the mark",
			mode:   deltaset.TombstoneMode,
			passes: []pass{full(oldA, itemB), {read: read(newA, itemC), delta: true}, full(oldA, itemB)},
			want: held{
				live:      two,
				mark:      30 * minute,
				stale:     1,
				lagging:   true,
				enteredAt: 3,
				reason:    deltaset.ReasonLagging,
			},
		},
		{
			name:   "the replica is read again until it catches up",
			mode:   deltaset.TombstoneMode,
			passes: []pass{full(newA, itemB, itemC), full(oldA, itemB), full(oldA, itemB), full(newA, itemB, itemC)},
			want:   held{live: two, mark: 30 * minute, stale: 2, enteredAt: 2, leftAt: 4},
		},
		{
			name: "the same state again is no lag", mode: deltaset.CountMode,
			passes: []pass{{read: counted(3, newA, itemB, itemC)}, {read: counted(3, newA, itemB, itemC)}},
			want:   held{live: two, mark: 30 * minute},
		},
		{
			name: "a newer top with a deletion is applied at once",
			mode: deltaset.CountMode,
			passes: []pass{
				{read: counted(3, newA, itemB, itemC)},
				{read: counted(3, newA, itemB, item("d", 40*minute, 0, "d1"))},
			},
			want: held{live: map[string]string{"a": "a2", "b": "b1", "d": "d1"}, mark: 40 * minute},
		},
		{
			name: "a deletion below the top of the read is applied at once", mode: deltaset.CountMode,
			passes: []pass{{read: counted(3, newA, itemB, itemC)}, {read: counted(2, itemB, itemC)}},
			want:   held{live: map[string]string{"b": "b1", "c": "c1"}, mark: 30 * minute},
		},
		{
			name: "a deletion of the newest item is applied once the grace has passed",
			mode: deltaset.CountMode,
			passes: []pass{
				{read: counted(3, newA, itemB, itemC)}, {read: counted(2, newA, itemB)},
				{read: counted(2, newA, itemB), advance: deltaset.DefaultStaleGrace},
			},
			want: held{
				live:      map[string]string{"a": "a2", "b": "b1"},
				mark:      20 * minute,
				stale:     1,
				accepted:  1,
				enteredAt: 2,
				leftAt:    3,
			},
		},
		{
			name: "a store restored from an older backup is served once the grace has passed",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(
					newA,
					itemB,
					itemC,
				),
				full(oldA, itemB),
				{read: read(oldA, itemB), advance: deltaset.DefaultStaleGrace / 2},
				{read: read(oldA, itemB), advance: deltaset.DefaultStaleGrace / 2},
			},
			want: held{live: one, mark: 20 * minute, stale: 2, accepted: 1, enteredAt: 2, leftAt: 4},
		},
		{
			name: "a read that is older does not revert a deletion",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(newA, itemB, itemC),
				{read: read(tomb("c", 40*minute)), delta: true},
				full(newA, itemB, itemC),
			},
			want: held{live: map[string]string{"a": "a2", "b": "b1"}, mark: 40 * minute, stale: 1, lagging: true,
				enteredAt: 3, reason: deltaset.ReasonLagging},
		},
		{
			name: "a delta between the lagging reads still applies",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(newA, itemB, itemC),
				full(oldA, itemB),
				{read: read(item("d", 50*minute, 0, "d1")), delta: true},
			},
			want: held{live: map[string]string{"a": "a2", "b": "b1", "c": "c1", "d": "d1"}, mark: 50 * minute, stale: 1,
				lagging: true, enteredAt: 2, reason: deltaset.ReasonLagging},
		},
		{
			name: "a lagging read still brings what is newer", mode: deltaset.TombstoneMode,
			passes: []pass{full(newA, itemB, itemC), full(oldA, itemB, item("e", 25*minute, 0, "e1"))},
			want: held{live: map[string]string{"a": "a2", "b": "b1", "c": "c1", "e": "e1"}, mark: 30 * minute, stale: 1,
				lagging: true, enteredAt: 2, reason: deltaset.ReasonLagging},
		},
		{
			name: "a lagging read removes no item, whatever its update time (a skewed writer clock)",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(newA, itemB, itemC, item("x", 5*minute, 0, "x1")), full(oldA, itemB),
			},
			want: held{live: map[string]string{"a": "a2", "b": "b1", "c": "c1", "x": "x1"}, mark: 30 * minute, stale: 1,
				lagging: true, enteredAt: 2, reason: deltaset.ReasonLagging},
		},
		{
			name: "a lagging read keeps a held tombstone and so refuses an older late item",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(newA, itemB, itemC), {read: read(tomb("b", 40*minute)), delta: true}, full(oldA, itemB, itemC),
			},
			want: held{live: map[string]string{"a": "a2", "c": "c1"}, mark: 40 * minute, stale: 1, lagging: true,
				enteredAt: 3, reason: deltaset.ReasonLagging},
		},
		{
			name:   "a read from the primary that lacks the newest item applies at once",
			mode:   deltaset.CountMode,
			passes: []pass{{read: counted(3, newA, itemB, itemC)}, {read: counted(2, newA, itemB), primary: true}},
			want:   held{live: map[string]string{"a": "a2", "b": "b1"}, mark: 20 * minute},
		},
		{
			name: "a read from the primary that is older than the held state is the state of the store",
			mode: deltaset.TombstoneMode, passes: []pass{full(newA, itemB, itemC), fromPrimary(oldA, itemB)},
			want: held{live: one, mark: 20 * minute},
		},
		{
			name:   "a read from the primary ends the episode of a lagging replica",
			mode:   deltaset.TombstoneMode,
			passes: []pass{full(newA, itemB, itemC), full(oldA, itemB), fromPrimary(newA, itemB, itemC)},
			want:   held{live: two, mark: 30 * minute, stale: 1, enteredAt: 2, leftAt: 3},
		},
	}...)

	return append(rows, removedRows(newA, itemB, itemC)...)
}

// removedRows are the runs where the relay removed item b (a read from the primary lacked it) and a read that may lag
// still holds it.
func removedRows(newA, itemB, itemC deltaset.Item) []staleRow {
	withoutB := pass{read: counted(2, newA, itemC)}
	all := map[string]string{"a": "a2", "b": "b1", "c": "c1"}
	noB := map[string]string{"a": "a2", "c": "c1"}
	kept := held{live: noB, mark: 30 * minute, stale: 1, lagging: true, enteredAt: 3, reason: deltaset.ReasonLagging}
	start := pass{read: counted(3, newA, itemB, itemC)}

	return []staleRow{
		{
			name:   "a full read from a replica that still holds a removed item does not bring it back",
			mode:   deltaset.CountMode,
			passes: []pass{start, withoutB, {read: counted(3, newA, itemB, itemC)}},
			want:   kept,
		},
		{
			name:   "a delta from a replica that still holds a removed item does not bring it back",
			mode:   deltaset.CountMode,
			passes: []pass{start, withoutB, {read: counted(2, itemB), delta: true}},
			want:   kept,
		},
		{
			name:   "a delta whose count shows the stale copy asks for a full read and does not bring it back",
			mode:   deltaset.CountMode,
			passes: []pass{start, withoutB, {read: counted(3, itemB), delta: true}},
			want:   held{live: noB, mark: 30 * minute, reason: deltaset.ReasonMismatch},
		},
		{
			name: "an item re-created with a newer version is served at once", mode: deltaset.CountMode,
			passes: []pass{start, withoutB, {read: counted(3, item("b", 40*minute, 0, "b2")), delta: true}},
			want:   held{live: map[string]string{"a": "a2", "b": "b2", "c": "c1"}, mark: 40 * minute},
		},
		{
			name:   "a read from the primary that holds an older version of a removed item is the truth",
			mode:   deltaset.CountMode,
			passes: []pass{start, withoutB, {read: counted(3, newA, itemB, itemC), primary: true}},
			want:   held{live: all, mark: 30 * minute},
		},
		{
			name: "the stale copy is taken as the state of the store once the grace has passed",
			mode: deltaset.CountMode,
			passes: []pass{
				start, withoutB, {read: counted(3, newA, itemB, itemC), advance: deltaset.DefaultStaleGrace},
			},
			want: held{live: all, mark: 30 * minute},
		},
		{
			name:   "a stale copy of a removed item is refused at the version it was removed with only",
			mode:   deltaset.CountMode,
			passes: []pass{start, withoutB, {read: counted(3, newA, item("b", 20*minute, 1, "b1r"), itemC)}},
			want:   held{live: map[string]string{"a": "a2", "b": "b1r", "c": "c1"}, mark: 30 * minute},
		},
		{
			name: "a tombstone holds the removal in tombstone mode and an older late item is refused",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(
					newA,
					itemB,
					itemC,
				),
				{read: read(tomb("b", 40*minute)), delta: true},
				{read: read(itemB), delta: true},
			},
			want: held{live: noB, mark: 40 * minute},
		},
		removedCapRow(),
	}
}

// removedCapRow removes RemovedCap+1 items in one read: the first by key is forgotten, so its stale copy is applied and
// the others are refused.
func removedCapRow() staleRow {
	keep := item("z", 100_000*minute, 0, "z1")
	all := make([]deltaset.Item, 0, deltaset.RemovedCap+1)

	for i := range deltaset.RemovedCap + 1 {
		all = append(all, item(fmt.Sprintf("k%05d", i), int64(i+1)*minute, 0, "old"))
	}

	return staleRow{
		name: "past the cap the oldest removal is forgotten", mode: deltaset.CountMode,
		passes: []pass{
			{read: counted(len(all)+1, append([]deltaset.Item{keep}, all...)...)},
			{read: counted(1, keep)},
			{read: counted(len(all)+1, append([]deltaset.Item{keep}, all...)...)},
		},
		want: held{
			live: map[string]string{"z": "z1", "k00000": "old"}, mark: 100_000 * minute, stale: 1, lagging: true,
			enteredAt: 3, reason: deltaset.ReasonLagging,
		},
	}
}

func TestSet_FullReadOlderThanHeld(t *testing.T) {
	t.Parallel()

	for _, tt := range staleRows() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, play(t, tt.mode, tt.passes))
		})
	}
}

// play hands the passes to a new set and gives what it holds at the end.
func play(t *testing.T, mode deltaset.Mode, passes []pass) held {
	t.Helper()

	set, clk := newSet(t, mode)
	got := held{}

	for i, one := range passes {
		clk.advance(one.advance)

		if !one.primary {
			one.read.Authority = deltaset.MayLag
		}

		var res deltaset.Result
		if one.delta {
			res = set.Delta(one.read)
		} else {
			res = set.Full(one.read)
		}

		if res.Transitions.LaggingEntered {
			got.enteredAt = i + 1
		}

		if res.Transitions.LaggingLeft {
			got.leftAt = i + 1
		}
	}

	stats := set.Stats()
	got.live, got.reason, got.mark = defs(set), set.Plan().Reason, stats.HighWater
	got.stale, got.accepted, got.lagging = stats.StaleFullReads, stats.StaleAccepted, stats.Lagging

	return got
}

// A replica that flaps between caught up and behind is reported once for each ten minutes, not once for each flip.
func TestSet_FullReadOlderThanHeld_Flapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		gap         time.Duration
		wantEntered int
		wantLeft    int
	}{
		{name: "flips each second are one pair", gap: time.Second, wantEntered: 1, wantLeft: 1},
		{name: "flips each minute are one pair for ten minutes", gap: time.Minute, wantEntered: 10, wantLeft: 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, clk := newSet(t, deltaset.TombstoneMode)
			newA, oldA := item("a", 10*minute, 0, "a2"), item("a", 5*minute, 0, "a1")
			entered, left := 0, 0

			for i := range 100 {
				clk.advance(tt.gap)

				one := oldA
				if i%2 == 1 {
					one = newA
				}

				res := set.Full(deltaset.Read{Items: []deltaset.Item{one}, Authority: deltaset.MayLag})
				if res.Transitions.LaggingEntered {
					entered++
				}

				if res.Transitions.LaggingLeft {
					left++
				}
			}

			assert.Equal(t, tt.wantEntered, entered)
			assert.Equal(t, tt.wantLeft, left)
		})
	}
}

// A read that is older and does not mention an unreadable key keeps the held item of the key, and its mark: nothing
// was learned about the key, so it is not reported as repaired.
func TestSet_FullReadOlderThanHeld_KeepsUnreadable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		items []deltaset.Item
		want  int
	}{
		{name: "the key is not mentioned", items: []deltaset.Item{item("c", 3*minute, 0, "{}")}, want: 1},
		{
			name:  "the key reads well again",
			items: []deltaset.Item{item("c", 3*minute, 0, "{}"), item("a", 2*minute, 0, "{}")}, want: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, _ := newSet(t, deltaset.TombstoneMode)
			set.Full(read(item("a", minute, 0, "{}"), item("b", 10*minute, 0, "{}")))
			set.Delta(read(deltaset.Item{Key: "a", Updated: 2 * minute, Unreadable: true}))
			assert.Equal(t, 1, set.Stats().UnreadableItems)

			set.Full(deltaset.Read{Items: tt.items, Authority: deltaset.MayLag})

			stats := set.Stats()
			assert.Equal(t, 1, stats.StaleFullReads, "the read was older")
			assert.Equal(t, tt.want, stats.UnreadableItems)
		})
	}
}
