package deltaset_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

func unreadable(key string, updated int64) deltaset.Item {
	return deltaset.Item{Key: key, Updated: updated, Unreadable: true}
}

func TestSet_Unreadable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		prime       []deltaset.Item
		full        bool
		items       []deltaset.Item
		wantFlags   map[string]string
		wantMark    int64
		wantChanged bool
	}{
		{
			name:      "a delta keeps the held definition",
			prime:     []deltaset.Item{item("a", minute, 0, `{"v":1}`)},
			items:     []deltaset.Item{unreadable("a", 5*minute)},
			wantFlags: map[string]string{"a": `{"v":1}`}, wantMark: minute,
		},
		{
			name:      "a delta with nothing held has no flag",
			items:     []deltaset.Item{unreadable("a", 5*minute)},
			wantFlags: map[string]string{},
		},
		{
			name:      "a full read keeps the held definition and does not count it as missing",
			prime:     []deltaset.Item{item("a", minute, 0, `{"v":1}`), item("b", minute, 0, `{"v":2}`)},
			full:      true,
			items:     []deltaset.Item{unreadable("a", 5*minute), item("b", 2*minute, 0, `{"v":3}`)},
			wantFlags: map[string]string{"a": `{"v":1}`, "b": `{"v":3}`}, wantMark: 2 * minute, wantChanged: true,
		},
		{
			name:      "a full read of a cold set leaves the key out",
			full:      true,
			items:     []deltaset.Item{unreadable("a", 5*minute), item("b", minute, 0, `{"v":2}`)},
			wantFlags: map[string]string{"b": `{"v":2}`}, wantMark: minute, wantChanged: true,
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
