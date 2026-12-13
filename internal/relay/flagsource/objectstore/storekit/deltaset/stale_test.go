package deltaset_test

import (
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

func full(items ...deltaset.Item) pass { return pass{read: read(items...)} }

// fromPrimary is a full read answered by the primary of the store.
func fromPrimary(items ...deltaset.Item) pass { return pass{read: read(items...), primary: true} }

func later(p pass, d time.Duration) pass {
	p.advance = d

	return p
}

var (
	// state two: what the primary holds; state one: an older replica of it (a is older, c has not arrived)
	a2, b1, c1 = item("a", 10*minute, 0, "a2"), item("b", 20*minute, 0, "b1"), item("c", 30*minute, 0, "c1")
	a1         = item("a", 5*minute, 0, "a1")
	two        = map[string]string{"a": "a2", "b": "b1", "c": "c1"}
	one        = map[string]string{"a": "a1", "b": "b1"}
)

func TestSet_FullReadOlderThanHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mode   deltaset.Mode
		passes []pass
		want   held
	}{
		{
			name: "a full read from a replica behind a full read changes nothing and keeps the mark",
			mode: deltaset.TombstoneMode, passes: []pass{full(a2, b1, c1), full(a1, b1)},
			want: held{live: two, mark: 30 * minute, stale: 1, lagging: true, enteredAt: 2, reason: deltaset.ReasonLagging},
		},
		{
			name:   "a full read behind a delta changes nothing and keeps the mark",
			mode:   deltaset.TombstoneMode,
			passes: []pass{full(a1, b1), {read: read(a2, c1), delta: true}, full(a1, b1)},
			want:   held{live: two, mark: 30 * minute, stale: 1, lagging: true, enteredAt: 3, reason: deltaset.ReasonLagging},
		},
		{
			name: "the replica is read again until it catches up",
			mode: deltaset.TombstoneMode, passes: []pass{full(a2, b1, c1), full(a1, b1), full(a1, b1), full(a2, b1, c1)},
			want: held{live: two, mark: 30 * minute, stale: 2, enteredAt: 2, leftAt: 4},
		},
		{
			name: "the same state again is no lag", mode: deltaset.CountMode,
			passes: []pass{{read: counted(3, a2, b1, c1)}, {read: counted(3, a2, b1, c1)}},
			want:   held{live: two, mark: 30 * minute},
		},
		{
			name: "a newer top with a deletion is applied at once", mode: deltaset.CountMode,
			passes: []pass{{read: counted(3, a2, b1, c1)}, {read: counted(3, a2, b1, item("d", 40*minute, 0, "d1"))}},
			want:   held{live: map[string]string{"a": "a2", "b": "b1", "d": "d1"}, mark: 40 * minute},
		},
		{
			name: "a deletion below the top of the read is applied at once", mode: deltaset.CountMode,
			passes: []pass{{read: counted(3, a2, b1, c1)}, {read: counted(2, b1, c1)}},
			want:   held{live: map[string]string{"b": "b1", "c": "c1"}, mark: 30 * minute},
		},
		{
			name: "a deletion of the newest item is applied once the grace has passed", mode: deltaset.CountMode,
			passes: []pass{
				{read: counted(3, a2, b1, c1)}, {read: counted(2, a2, b1)},
				later(pass{read: counted(2, a2, b1)}, deltaset.DefaultStaleGrace),
			},
			want: held{live: map[string]string{"a": "a2", "b": "b1"}, mark: 20 * minute, stale: 1, accepted: 1, enteredAt: 2,
				leftAt: 3},
		},
		{
			name: "a store restored from an older backup is served once the grace has passed", mode: deltaset.TombstoneMode,
			passes: []pass{
				full(a2, b1, c1), full(a1, b1), later(full(a1, b1), deltaset.DefaultStaleGrace/2),
				later(full(a1, b1), deltaset.DefaultStaleGrace/2),
			},
			want: held{live: one, mark: 20 * minute, stale: 2, accepted: 1, enteredAt: 2, leftAt: 4},
		},
		{
			name: "a read that is older does not revert a deletion", mode: deltaset.TombstoneMode,
			passes: []pass{full(a2, b1, c1), {read: read(tomb("c", 40*minute)), delta: true}, full(a2, b1, c1)},
			want: held{live: map[string]string{"a": "a2", "b": "b1"}, mark: 40 * minute, stale: 1, lagging: true,
				enteredAt: 3, reason: deltaset.ReasonLagging},
		},
		{
			name: "a delta between the lagging reads still applies", mode: deltaset.TombstoneMode,
			passes: []pass{full(a2, b1, c1), full(a1, b1), {read: read(item("d", 50*minute, 0, "d1")), delta: true}},
			want: held{live: map[string]string{"a": "a2", "b": "b1", "c": "c1", "d": "d1"}, mark: 50 * minute, stale: 1,
				lagging: true, enteredAt: 2, reason: deltaset.ReasonLagging},
		},
		{
			name: "a lagging read still brings what is newer", mode: deltaset.TombstoneMode,
			passes: []pass{full(a2, b1, c1), full(a1, b1, item("e", 25*minute, 0, "e1"))},
			want: held{live: map[string]string{"a": "a2", "b": "b1", "c": "c1", "e": "e1"}, mark: 30 * minute, stale: 1,
				lagging: true, enteredAt: 2, reason: deltaset.ReasonLagging},
		},
		{
			name: "a lagging read removes no item, whatever its update time (a skewed writer clock)",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(a2, b1, c1, item("x", 5*minute, 0, "x1")), full(a1, b1),
			},
			want: held{live: map[string]string{"a": "a2", "b": "b1", "c": "c1", "x": "x1"}, mark: 30 * minute, stale: 1,
				lagging: true, enteredAt: 2, reason: deltaset.ReasonLagging},
		},
		{
			name: "a lagging read keeps a held tombstone and so refuses an older late item",
			mode: deltaset.TombstoneMode,
			passes: []pass{
				full(a2, b1, c1), {read: read(tomb("b", 40*minute)), delta: true}, full(a1, b1, c1),
			},
			want: held{live: map[string]string{"a": "a2", "c": "c1"}, mark: 40 * minute, stale: 1, lagging: true,
				enteredAt: 3, reason: deltaset.ReasonLagging},
		},
		{
			name: "a read from the primary that lacks the newest item applies at once", mode: deltaset.CountMode,
			passes: []pass{{read: counted(3, a2, b1, c1)}, {read: counted(2, a2, b1), primary: true}},
			want:   held{live: map[string]string{"a": "a2", "b": "b1"}, mark: 20 * minute},
		},
		{
			name: "a read from the primary that is older than the held state is the state of the store",
			mode: deltaset.TombstoneMode, passes: []pass{full(a2, b1, c1), fromPrimary(a1, b1)},
			want: held{live: one, mark: 20 * minute},
		},
		{
			name: "a read from the primary ends the episode of a lagging replica", mode: deltaset.TombstoneMode,
			passes: []pass{full(a2, b1, c1), full(a1, b1), fromPrimary(a2, b1, c1)},
			want:   held{live: two, mark: 30 * minute, stale: 1, enteredAt: 2, leftAt: 3},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, clk := newSet(t, tt.mode)
			got := held{}

			for i, p := range tt.passes {
				clk.advance(p.advance)

				if !p.primary {
					p.read.Authority = deltaset.MayLag
				}

				var res deltaset.Result
				if p.delta {
					res = set.Delta(p.read)
				} else {
					res = set.Full(p.read)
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
			assert.Equal(t, tt.want, got)
		})
	}
}
