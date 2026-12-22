package deltaset_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

func TestSet_MaxUpdated(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.TombstoneMode)
	set.Full(read(
		item("a", 100, 0, "{}"),
		item("b", 500, 0, "{}"),
		tomb("deleted", 900),
	))

	tests := []struct {
		name    string
		upper   int64
		bounded bool
		want    int64
	}{
		{name: "unbounded ignores deleted items", bounded: false, want: 500},
		{name: "bounded caps future writer clocks", upper: 200, bounded: true, want: 100},
		{name: "bounded below all items returns zero", upper: 50, bounded: true, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, set.MaxUpdated(tt.upper, tt.bounded))
		})
	}
}
