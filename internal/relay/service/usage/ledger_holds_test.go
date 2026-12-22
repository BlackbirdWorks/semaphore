package usage_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
)

// A generation takes over the set of the one it replaces only when it holds exactly the same flags and the set is
// live.
func TestSet_HoldsAll(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		asks     []string
		release  bool
		wantHold bool
	}{
		{name: "the same flags", asks: []string{"a", "b", "c"}, wantHold: true},
		{name: "the same flags in another order", asks: []string{"c", "a", "b"}, wantHold: true},
		{name: "one flag fewer", asks: []string{"a", "b"}},
		{name: "one flag more", asks: []string{"a", "b", "c", "d"}},
		{name: "one flag replaced", asks: []string{"a", "b", "d"}},
		{name: "no flags", asks: nil},
		{name: "a released set", release: true, asks: []string{"a", "b", "c"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ledger, _ := newLedger(t)
			set := ledger.Retain("s", 3, slices.Values(names("a", "b", "c")))

			if tt.release {
				set.Release()
			}

			assert.Equal(t, tt.wantHold, set.HoldsAll(len(tt.asks), slices.Values(tt.asks)))
		})
	}

	t.Run("a nil set", func(t *testing.T) {
		t.Parallel()

		var set *usage.Set

		assert.False(t, set.HoldsAll(0, slices.Values([]string(nil))))
	})
}
