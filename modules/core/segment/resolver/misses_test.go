package resolver_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// The lookups that the cache does not answer go to the store in one call, in the order of the call, whatever their
// number (a few, a batch past eight) and wherever they stand among the lookups that were answered by the cache or
// refused.
func TestResolver_MissesAmongAnsweredLookups(t *testing.T) {
	t.Parallel()

	many := make([]segment.Lookup, 0, 12)
	manyStates := make([]segment.State, 0, 12)
	wantMany := make([]string, 0, 12)

	for i := range 12 {
		id := "u" + strconv.Itoa(i)
		many = append(many, lk(segBeta, id))
		manyStates = append(manyStates, segment.NotMember)
		wantMany = append(wantMany, segBeta+":"+id)
	}

	tests := []struct {
		name       string
		lookups    []segment.Lookup
		wantStates []segment.State
		wantCall   []string
	}{
		{
			name: "one miss", lookups: []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member}, wantCall: []string{segBeta + ":" + idAlice},
		},
		{
			name: "misses after a lookup the cache answers", lookups: []segment.Lookup{
				lk(segBeta, idZed), lk(segBeta, idAlice), lk(segBeta, "x"),
			},
			wantStates: []segment.State{segment.NotMember, segment.Member, segment.NotMember},
			wantCall:   []string{segBeta + ":" + idAlice, segBeta + ":x"},
		},
		{
			name: "a miss after an oversized id", lookups: []segment.Lookup{
				lk(segBeta, strings.Repeat("a", 600)), lk(segBeta, idAlice),
			},
			wantStates: []segment.State{segment.NotMember, segment.Member},
			wantCall:   []string{segBeta + ":" + idAlice},
		},
		{name: "more misses than a small batch", lookups: many, wantStates: manyStates, wantCall: wantMany},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := betaStore()
			res := newResolver(t, store, nil)

			// the cache answers zed from now on
			require.NoError(t, res.Contains(t.Context(), []segment.Lookup{lk(segBeta, idZed)}))

			before := len(store.callList())

			lookups := slices.Clone(tt.lookups)
			require.NoError(t, res.Contains(t.Context(), lookups))

			assert.Equal(t, tt.wantStates, states(lookups))
			assert.Equal(t, [][]string{tt.wantCall}, store.callList()[before:])
		})
	}
}
