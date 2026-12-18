package storecore_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/internal/storecore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// lockToken is the token of the lease the tests take.
const lockToken = "tok"

// batchesOf cuts n numbered ids in batches of size.
func batchesOf(n, size int) [][]string {
	out := make([][]string, 0, n/size+1)

	for start := 0; start < n; start += size {
		batch := make([]string, 0, size)
		for i := start; i < min(start+size, n); i++ {
			batch = append(batch, "id-"+strconv.Itoa(i))
		}

		out = append(out, batch)
	}

	return out
}

// TestStore_applyKeys_keys: the member keys of every batch are written, in order and in chunks, and an empty change
// only checks the lock.
func TestStore_applyKeys_keys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		batches   [][]string
		wantTotal int64
	}{
		{name: "no batch"},
		{name: "an empty batch", batches: [][]string{{}}},
		{name: "one id", batches: batchesOf(1, 1), wantTotal: 1},
		{name: "many small batches", batches: batchesOf(1200, 7), wantTotal: 1200},
		{name: "one big batch", batches: batchesOf(1200, 1200), wantTotal: 1200},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			back := newBackend()
			core := storecore.New(back)
			ref := &store.Ref{Name: "s", Key: segKey, Layout: store.LayoutKeys}

			held, lockErr := core.Lock(t.Context(), ref, lockToken, time.Minute)
			require.NoError(t, lockErr)
			require.True(t, held)

			changed, held, err := core.Apply(
				t.Context(), ref, &store.Change{Token: lockToken, TTL: time.Minute, Batches: tt.batches})
			require.NoError(t, err)
			assert.True(t, held)
			assert.Equal(t, tt.wantTotal, changed)

			var want []string

			for _, batch := range tt.batches {
				for _, id := range batch {
					want = append(want, segKey+id)
				}
			}

			var got []string

			for _, key := range back.Keys() {
				if strings.HasPrefix(key, segKey+"id-") {
					got = append(got, key)
				}
			}

			slices.Sort(want)
			slices.Sort(got)
			assert.Equal(t, want, got)
		})
	}
}

func BenchmarkStore_applyKeys(b *testing.B) {
	back := newBackend()
	core := storecore.New(back)
	ref := &store.Ref{Name: "s", Key: segKey, Layout: store.LayoutKeys}
	batches := batchesOf(5000, 100)

	held, err := core.Lock(b.Context(), ref, lockToken, time.Hour)
	require.NoError(b, err)
	require.True(b, held)

	b.ReportAllocs()

	for b.Loop() {
		_, _, err = core.Apply(b.Context(), ref, &store.Change{Token: lockToken, TTL: time.Hour, Batches: batches})
		require.NoError(b, err)
	}
}
