//go:build !docker && bench

package dynamodbstore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// BenchmarkApply_keys adds and then removes 100 members of a keys segment against the in-memory fake: the keys of the
// member items are built for each id. It reports; it asserts nothing.
func BenchmarkApply_keys(b *testing.B) {
	backend, err := dynamodbstore.New(newFake(dynamodbstore.RequiredActions()), "segments")
	require.NoError(b, err)

	ctx := b.Context()
	ref := refOf(segKeys)
	ids := memberIDs(100)

	held, err := backend.Lock(ctx, ref, ownerA, time.Minute)
	require.NoError(b, err)
	require.True(b, held)

	b.ReportAllocs()

	for b.Loop() {
		for _, remove := range []bool{false, true} {
			_, _, err = backend.Apply(ctx, ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{ids}, Remove: remove,
			})
			require.NoError(b, err)
		}
	}
}
