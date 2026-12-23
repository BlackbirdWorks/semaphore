package resolver_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// Many callers ask the same id while the store blocks where its context does not reach: they share one call, all of
// them end at the wait deadline of that call (CallTimeout + DefaultWaitGrace, none waits longer), the store is asked
// once, and its late answer, when it comes, leaves no call behind and keeps only the answer for its own id. The bubble
// has its own clock: nothing waits in real time.
func TestResolver_Contains_ManyWaitersOfOneBlockedCallEndTogether(t *testing.T) {
	t.Parallel()

	const (
		waiters = 100
		timeout = 10 * time.Millisecond
	)

	synctest.Test(t, func(t *testing.T) {
		store := deafStore(t)
		res := newResolver(t, store, &resolver.Options{CallTimeout: timeout, MaxOverdue: waiters})

		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			errs    = make([]error, 0, waiters)
			ended   = make([]time.Duration, 0, waiters)
			started = time.Now()
		)

		for range waiters {
			wg.Go(func() {
				err := res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})

				mu.Lock()
				defer mu.Unlock()

				errs = append(errs, err)
				ended = append(ended, time.Since(started))
			})
		}

		wg.Wait()
		// the waiters ended at the wait deadline; the resolver marks the call overdue in a goroutine of its own, which
		// may not have run yet: wait until every goroutine of the bubble is blocked before the status is read
		synctest.Wait()

		require.Len(t, errs, waiters)

		wantWaited := timeout + resolver.DefaultWaitGrace

		for i := range errs {
			require.ErrorIs(t, errs[i], resolver.ErrWaiting)
			assert.Equal(t, wantWaited, ended[i], "every waiter ends at the wait deadline of the shared call")
		}

		assert.Equal(t, [][]string{{callAlice}}, store.callList(), "one call to the store for all of them")

		status := res.Status()
		assert.Equal(t, uint64(waiters-1), status.Segments[segBeta].Joined)
		assert.Equal(t, 1, status.Overdue, "the call is still out")

		close(store.gate) // the store answers at last
		synctest.Wait()

		status = res.Status()
		assert.Equal(t, 0, status.Overdue)
		assert.Equal(t, 0, status.Running)

		// what the late answer keeps is the answer for its own id (the flight was never replaced), and nothing else
		again := []segment.Lookup{lk(segBeta, idAlice)}

		require.NoError(t, res.Contains(context.Background(), again))
		assert.Equal(t, []segment.State{segment.Member}, states(again))
		assert.Equal(t, 1, res.Status().Segments[segBeta].Entries)
		assert.Equal(
			t,
			[][]string{{callAlice}},
			store.callList(),
			"answered from the cache, the store is not asked again",
		)
	})
}

// The store call counters count what the store saw: a miss is one call for all the misses of a request, a hit is none.
func TestCounters_StoreCalls(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fail      error
		name      string
		lookups   [][]segment.Lookup
		wantCalls uint64
		wantFails uint64
	}{
		{name: "a miss", lookups: [][]segment.Lookup{{lk(segBeta, idAlice)}}, wantCalls: 1},
		{
			name:      "a hit after a miss",
			lookups:   [][]segment.Lookup{{lk(segBeta, idAlice)}, {lk(segBeta, idAlice)}},
			wantCalls: 1,
		},
		{
			name:      "two misses of one request are one call",
			lookups:   [][]segment.Lookup{{lk(segBeta, idAlice), lk(segBeta, idZed)}},
			wantCalls: 1,
		},
		{
			name: "a failing store", lookups: [][]segment.Lookup{{lk(segBeta, idAlice)}}, fail: errStore,
			wantCalls: 1, wantFails: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counters := &resolver.Counters{}
			store := betaStore()
			store.fail = tt.fail
			res := newResolver(t, store, &resolver.Options{Observer: counters})

			for _, lookups := range tt.lookups {
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = res.Contains(context.Background(), lookups)
			}

			stats := counters.Snapshot()
			assert.Equal(t, tt.wantCalls, stats.StoreCalls)
			assert.Equal(t, tt.wantFails, stats.StoreFailed)
		})
	}
}
