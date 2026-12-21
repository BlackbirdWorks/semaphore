package resolver_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// A failed round trip to the store is counted once. A caller that joins a flight that fails and also starts a call of
// its own that succeeds did not start the failing call: it is not a failed store call of its own, so StoreFailed
// counts the call of the other caller only.
func TestCounters_StoreFailedCountsEachFailedCallOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// second is what the second caller asks, after the first caller has a call in flight for (segBeta, alice)
		second []segment.Lookup
		want   resolver.Stats
	}{
		{
			name:   "a joiner that starts a good call",
			second: []segment.Lookup{lk(segBeta, idAlice), lk(segGamma, idAlice)},
			want:   resolver.Stats{StoreCalls: 2, StoreFailed: 1},
		},
		{
			name:   "a joiner that starts nothing",
			second: []segment.Lookup{lk(segBeta, idAlice)},
			want:   resolver.Stats{StoreCalls: 1, StoreFailed: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				counters := &resolver.Counters{}
				store := &fakeStore{
					data:         members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}}),
					failSegments: map[string]bool{segBeta: true},
					gate:         make(chan struct{}),
				}
				res := newResolver(t, store, &resolver.Options{Observer: counters})

				var wg sync.WaitGroup

				//nolint:errcheck // test checks state or concurrency; return error not under test
				wg.Go(func() { _ = res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}) })
				synctest.Wait() // the first call is out, held by the gate

				//nolint:errcheck // test checks state or concurrency; return error not under test
				wg.Go(func() { _ = res.Contains(context.Background(), tt.second) })
				synctest.Wait()

				close(store.gate)
				wg.Wait()

				stats := counters.Snapshot()
				got := resolver.Stats{StoreCalls: stats.StoreCalls, StoreFailed: stats.StoreFailed}
				assert.Equal(t, tt.want, got)
				require.Len(t, store.callList(), int(tt.want.StoreCalls), "the store saw as many calls")
			})
		})
	}
}

// A flight that fails is a failed round trip of the store, whether or not its caller is still there to see it: a caller
// that left (its deadline, a closed connection) before the store failed must not make a failing store look healthy.
func TestCounters_StoreFailedCountsAFlightThatFailsAfterItsCallerLeft(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		counters := &resolver.Counters{}
		store := &fakeStore{
			data:         members(map[string][]string{segBeta: {idAlice}}),
			failSegments: map[string]bool{segBeta: true},
			gate:         make(chan struct{}),
		}
		res := newResolver(t, store, &resolver.Options{Observer: counters})

		ctx, cancel := context.WithCancel(context.Background())

		var wg sync.WaitGroup

		//nolint:errcheck // test checks state or concurrency; return error not under test
		wg.Go(func() { _ = res.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) })
		synctest.Wait() // the call is out, held by the gate

		cancel() // the caller leaves
		wg.Wait()

		close(store.gate) // the store fails now
		synctest.Wait()

		stats := counters.Snapshot()
		assert.Equal(t, resolver.Stats{StoreCalls: 1, StoreFailed: 1},
			resolver.Stats{StoreCalls: stats.StoreCalls, StoreFailed: stats.StoreFailed})
	})
}

// A hundred callers that share one failing flight see one failed round trip of the store, not a hundred.
func TestCounters_StoreFailedCountsASharedFlightOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		counters := &resolver.Counters{}
		store := &fakeStore{
			data:         members(map[string][]string{segBeta: {idAlice}}),
			failSegments: map[string]bool{segBeta: true},
			gate:         make(chan struct{}),
		}
		res := newResolver(t, store, &resolver.Options{Observer: counters})

		var wg sync.WaitGroup

		for range 100 {
			//nolint:errcheck // test checks state or concurrency; return error not under test
			wg.Go(func() { _ = res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}) })
		}

		synctest.Wait()
		close(store.gate)
		wg.Wait()

		stats := counters.Snapshot()
		assert.Equal(t, resolver.Stats{StoreCalls: 1, StoreFailed: 1},
			resolver.Stats{StoreCalls: stats.StoreCalls, StoreFailed: stats.StoreFailed})
		assert.Len(t, store.callList(), 1)
	})
}
