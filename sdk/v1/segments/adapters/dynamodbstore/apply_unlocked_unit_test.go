//go:build !docker

package dynamodbstore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// TestStore_Apply_provesLockWithoutChanges: a call that changes nothing still proves the lock, so a lost lock is
// found out (held false) for every layout and for every shape of "nothing to write".
func TestStore_Apply_provesLockWithoutChanges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		segment  string
		seed     []string
		batches  [][]string
		remove   bool
		takeLock bool
		wantHeld bool
	}{
		{name: "set no batches lost", segment: segSet},
		{name: "keys no batches lost", segment: segKeys},
		{name: "set empty batch lost", segment: segSet, batches: [][]string{{}}},
		{name: "keys empty batch lost", segment: segKeys, batches: [][]string{{}}},
		{name: "keys all present lost", segment: segKeys, seed: []string{"a"}, batches: [][]string{{"a"}}},
		{name: "keys remove absent lost", segment: segKeys, remove: true, batches: [][]string{{"z"}}},
		{name: "set no batches held", segment: segSet, takeLock: true, wantHeld: true},
		{name: "keys no batches held", segment: segKeys, takeLock: true, wantHeld: true},
		{
			name: "keys all present held", segment: segKeys, seed: []string{"a"}, batches: [][]string{{"a"}},
			takeLock: true, wantHeld: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(tt.segment)

			held, err := env.store.Lock(instantCtx(t), ref, ownerB, time.Minute) // another writer holds it
			require.NoError(t, err)
			require.True(t, held)

			if len(tt.seed) > 0 {
				_, _, err = env.store.Apply(instantCtx(t), ref, &store.Change{
					Token: ownerB, TTL: time.Minute, Batches: [][]string{tt.seed},
				})
				require.NoError(t, err)
			}

			token := ownerB
			if !tt.takeLock {
				token = ownerA
			}

			_, held, err = env.store.Apply(instantCtx(t), ref, &store.Change{
				Token: token, TTL: time.Minute, Batches: tt.batches, Remove: tt.remove,
			})
			require.NoError(t, err)
			assert.Equal(t, tt.wantHeld, held)
		})
	}
}
