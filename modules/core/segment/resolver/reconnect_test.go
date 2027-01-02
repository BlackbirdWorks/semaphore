package resolver_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// reconnectingStore is a failing store that reports a count of succeeded reconnects that the test sets.
type reconnectingStore struct {
	fakeStore

	succeeded atomic.Uint64
}

func (s *reconnectingStore) Capabilities() segment.Capabilities {
	return segment.Capabilities{Reconnect: s}
}

func (s *reconnectingStore) Reconnects() segment.Reconnects {
	return segment.Reconnects{Succeeded: s.succeeded.Load()}
}

// An open breaker probes early once for each rise of the count of reconnects of its store, and for nothing else.
func TestResolver_Contains_ProbesAfterReconnect(t *testing.T) {
	t.Parallel()

	type step struct {
		succeeded uint64 // the count the store reports at this lookup
		replace   bool   // a reconfiguration puts a new store in place before the lookup
		wantCalls int    // calls to all stores so far
	}

	tests := []struct {
		name  string
		steps []step
	}{
		{
			name: "a count that rises lets one probe through for each rise",
			steps: []step{
				{succeeded: 1, wantCalls: 2},
				{succeeded: 1, wantCalls: 2},
				{succeeded: 2, wantCalls: 3},
			},
		},
		{
			name: "a count that drops and returns lets no probe through",
			steps: []step{
				{succeeded: 2, wantCalls: 2},
				{succeeded: 0, wantCalls: 2},
				{succeeded: 2, wantCalls: 2},
				{succeeded: 3, wantCalls: 3},
			},
		},
		{
			name: "a new store that counts from the start probes at its first reconnect",
			steps: []step{
				{succeeded: 2, wantCalls: 2},
				{succeeded: 0, replace: true, wantCalls: 2},
				{succeeded: 1, wantCalls: 3},
			},
		},
		{
			name: "a new store with the same count lets no probe through until the next reconnect",
			steps: []step{
				{succeeded: 2, wantCalls: 2},
				{succeeded: 2, replace: true, wantCalls: 2},
				{succeeded: 3, wantCalls: 3},
			},
		},
		{
			name: "a reconnect that no lookup saw before the replacement still lets its probe through",
			steps: []step{
				{succeeded: 1, replace: true, wantCalls: 2},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Hour, NoCache: true}
			stores := []*reconnectingStore{{fail: errStore}}
			res := newResolver(t, stores[0], &resolver.Options{
				Default: opts,
				Now:     func() time.Time { return time.Unix(0, 0).UTC() },
			})
			lookup := []segment.Lookup{lk(segBeta, idAlice)}

			require.Error(t, res.Contains(t.Context(), lookup), "the breaker opens")

			for i, next := range tt.steps {
				store := stores[len(stores)-1]
				if next.replace {
					store = &reconnectingStore{fail: errStore}
					stores = append(stores, store)
				}

				store.succeeded.Store(next.succeeded)

				if next.replace {
					apply, err := res.PrepareReconfigure(store, map[string]resolver.SegmentOptions{segBeta: opts})
					require.NoError(t, err)
					apply()
				}

				require.Error(t, res.Contains(t.Context(), lookup))

				calls := 0
				for _, s := range stores {
					calls += len(s.callList())
				}

				assert.Equal(t, next.wantCalls, calls, "step %d", i)
			}
		})
	}
}
