package deltaset_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

func unreadable() deltaset.Item {
	return deltaset.Item{Key: "a", Updated: 5 * minute, Unreadable: true}
}

func TestSet_Unreadable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantFlags   map[string]string
		name        string
		prime       []deltaset.Item
		items       []deltaset.Item
		wantMark    int64
		full        bool
		wantChanged bool
	}{
		{
			name:      "a delta keeps the held definition",
			prime:     []deltaset.Item{item("a", minute, 0, `{"v":1}`)},
			items:     []deltaset.Item{unreadable()},
			wantFlags: map[string]string{"a": `{"v":1}`}, wantMark: 5 * minute,
		},
		{
			name:      "a delta with nothing held has no flag",
			items:     []deltaset.Item{unreadable()},
			wantFlags: map[string]string{}, wantMark: 5 * minute,
		},
		{
			name:      "a full read keeps the held definition and does not count it as missing",
			prime:     []deltaset.Item{item("a", minute, 0, `{"v":1}`), item("b", minute, 0, `{"v":2}`)},
			full:      true,
			items:     []deltaset.Item{unreadable(), item("b", 2*minute, 0, `{"v":3}`)},
			wantFlags: map[string]string{"a": `{"v":1}`, "b": `{"v":3}`}, wantMark: 5 * minute, wantChanged: true,
		},
		{
			name:      "a full read of a cold set leaves the key out",
			full:      true,
			items:     []deltaset.Item{unreadable(), item("b", minute, 0, `{"v":2}`)},
			wantFlags: map[string]string{"b": `{"v":2}`}, wantMark: 5 * minute, wantChanged: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, _ := newSet(t, deltaset.TombstoneMode)
			set.Full(read(tt.prime...))

			var res deltaset.Result
			if tt.full {
				res = set.Full(read(tt.items...))
			} else {
				res = set.Delta(read(tt.items...))
			}

			require.Equal(t, deltaset.Committed, res.Outcome)
			assert.Equal(t, tt.wantFlags, defs(set))
			assert.Equal(t, tt.wantMark, set.Stats().HighWater)
			assert.Equal(t, tt.wantChanged, res.Changed)
		})
	}
}

func TestSet_Held(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full(read(item("a", minute, 0, "{}"), tomb("b", 2*minute)))

	tests := []struct {
		key         string
		wantUpdated int64
		wantHeld    bool
	}{
		{key: "a", wantUpdated: minute, wantHeld: true},
		{key: "b", wantUpdated: 2 * minute, wantHeld: true},
		{key: "c"},
	}

	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			t.Parallel()

			updated, held := set.Held(tt.key)
			assert.Equal(t, tt.wantUpdated, updated)
			assert.Equal(t, tt.wantHeld, held)
		})
	}
}

func TestSet_MarkDeltaUnavailable(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full(read(item("a", minute, 0, "{}")))

	first := set.MarkDeltaUnavailable()
	assert.Equal(t, deltaset.NeedFull, first.Outcome)
	assert.True(t, first.Transitions.DeltaUnavailableEntered)
	assert.True(t, set.Stats().DeltaUnavailable)

	again := set.MarkDeltaUnavailable()
	assert.False(t, again.Transitions.DeltaUnavailableEntered, "one transition")

	full := set.Full(read(item("a", minute, 0, "{}")))
	assert.False(t, full.Transitions.DeltaUnavailableCleared, "a full read does not use the delta")
	assert.Equal(t, deltaset.ReasonDeltaUnavailable, set.Stats().LastFullReason)
	assert.Equal(t, "deltaUnavailable", deltaset.ReasonDeltaUnavailable.String())

	delta := set.Delta(read())
	assert.True(t, delta.Transitions.DeltaUnavailableCleared)
	assert.False(t, set.Stats().DeltaUnavailable)
}

func TestSet_Unreadable_FutureDoesNotMoveTheMark(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full(read(item("a", minute, 0, `{"v":1}`)))

	bad := deltaset.Item{Key: "a", Updated: 100 * minute, Unreadable: true}
	res := set.Delta(deltaset.Read{Items: []deltaset.Item{bad}, StoreNow: 2 * minute, HasStoreNow: true})

	require.Equal(t, deltaset.Committed, res.Outcome)
	assert.Equal(t, minute, set.Stats().HighWater)
	assert.Equal(t, 1, res.FutureItems)
}

func TestSet_UnreadableItems(t *testing.T) {
	t.Parallel()

	badAt := func(key string, updated int64) deltaset.Item {
		return deltaset.Item{Key: key, Updated: updated, Unreadable: true}
	}

	type step struct {
		name  string
		items []deltaset.Item
		want  int
		full  bool
	}

	steps := []step{
		{
			name: "a clean full read", full: true,
			items: []deltaset.Item{item("a", minute, 0, "{}"), item("b", minute, 0, "{}")},
		},
		{name: "a delta finds one", items: []deltaset.Item{badAt("a", 2*minute)}, want: 1},
		{name: "a delta finds a second", items: []deltaset.Item{badAt("b", 3*minute)}, want: 2},
		{name: "the same one again is still one key", items: []deltaset.Item{badAt("b", 4*minute)}, want: 2},
		{name: "a delta that reads nothing keeps both", want: 2},
		{
			name:  "a full read that finds both",
			full:  true,
			want:  2,
			items: []deltaset.Item{badAt("a", 2*minute), badAt("b", 4*minute)},
		},
		{name: "a repair by a delta", items: []deltaset.Item{item("a", 5*minute, 0, "{}")}, want: 1},
		{name: "a delete by a delta", items: []deltaset.Item{tomb("b", 6*minute)}, want: 0},
		{name: "a delta finds one again", items: []deltaset.Item{badAt("a", 7*minute)}, want: 1},
		{
			name:  "a full read that finds it repaired",
			full:  true,
			want:  0,
			items: []deltaset.Item{item("a", 8*minute, 0, "{}")},
		},
		{name: "a full read that finds one", full: true, want: 1, items: []deltaset.Item{badAt("a", 9*minute)}},
		{name: "a full read without the key", full: true, want: 0},
	}

	set, _ := newSet(t, deltaset.TombstoneMode)

	for _, stage := range steps {
		var res deltaset.Result
		if stage.full {
			res = set.Full(read(stage.items...))
		} else {
			res = set.Delta(read(stage.items...))
		}

		require.Equal(t, deltaset.Committed, res.Outcome, stage.name)
		assert.Equal(t, stage.want, set.Stats().UnreadableItems, stage.name)
	}
}
