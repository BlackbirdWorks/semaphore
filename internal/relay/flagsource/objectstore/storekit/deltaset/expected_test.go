package deltaset_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// held returns ten live items A..J at update time 100.
func heldTen() map[string]deltaset.Item {
	held := map[string]deltaset.Item{}

	for _, k := range []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"} {
		held[k] = deltaset.Item{Key: k, Updated: 100}
	}

	return held
}

func live(key string) deltaset.Item {
	return deltaset.Item{Key: key, Updated: 200, Definition: []byte(`{}`)}
}

// TestExpectedCount: the store count after each change is compared with ExpectedCount(held, delta), where the delta
// holds what the store returns for the window. A scenario whose expected count differs from the store count asks for a
// full read.
func TestExpectedCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		delta        []deltaset.Item
		storeCount   int
		wantExpected int
		wantMismatch bool
	}{
		{name: "nothing changed", delta: nil, storeCount: 10, wantExpected: 10},
		{name: "insert", delta: []deltaset.Item{live("K")}, storeCount: 11, wantExpected: 11},
		{name: "update", delta: []deltaset.Item{live("B")}, storeCount: 10, wantExpected: 10},
		{name: "delete", delta: nil, storeCount: 9, wantExpected: 10, wantMismatch: true},
		{
			name: "delete plus insert", delta: []deltaset.Item{live("K")}, storeCount: 10,
			wantExpected: 11, wantMismatch: true,
		},
		{
			name: "delete plus update", delta: []deltaset.Item{live("B")}, storeCount: 9,
			wantExpected: 10, wantMismatch: true,
		},
		{
			name: "rename", delta: []deltaset.Item{live("K")}, storeCount: 10,
			wantExpected: 11, wantMismatch: true,
		},
		{
			name:         "delete and re-create the same key",
			delta:        []deltaset.Item{live("A")},
			storeCount:   10,
			wantExpected: 10,
		},
		{
			name: "tombstone of a held key", delta: []deltaset.Item{{Key: "A", Updated: 200, Deleted: true}},
			storeCount: 9, wantExpected: 9,
		},
		{
			name: "tombstone of an unknown key", delta: []deltaset.Item{{Key: "Z", Updated: 200, Deleted: true}},
			storeCount: 10, wantExpected: 10,
		},
		{
			name:         "older tombstone is refused",
			delta:        []deltaset.Item{{Key: "A", Updated: 50, Deleted: true}},
			storeCount:   10,
			wantExpected: 10,
		},
		{
			// the documented blind spot: the counts agree, so it is missed until the backstop.
			name: "delete plus hidden insert", delta: nil, storeCount: 10, wantExpected: 10,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := deltaset.ExpectedCount(heldTen(), tt.delta)
			assert.Equal(t, tt.wantExpected, got)
			assert.Equal(t, tt.wantMismatch, got != tt.storeCount)
		})
	}
}
