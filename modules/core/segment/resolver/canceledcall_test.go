package resolver_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// A call that the store ended because its caller left (an error that matches [context.Canceled], as the Redis and
// Valkey providers return for a cancelled call) is not a failure of the store: no breaker counts it, the call is not
// a failed call, and nothing is cached from it. A store that fails the same way for another reason is counted.
func TestACallTheStoreEndedAsCanceledIsNotAStoreFailure(t *testing.T) {
	t.Parallel()

	const calls = 8 // more than the failures that open a breaker

	tests := []struct {
		fail         error
		name         string
		wantBreaker  resolver.BreakerState
		wantFailed   uint64
		wantFailures int
	}{
		{
			name:        "the caller left",
			fail:        fmt.Errorf("store: canceled: %w", context.Canceled),
			wantBreaker: resolver.BreakerClosed,
		},
		{
			name:         "the store failed",
			fail:         errStore,
			wantFailed:   calls, // the calls after the breaker opened are refused: failed calls too
			wantFailures: resolver.DefaultBreakerFailures,
			wantBreaker:  resolver.BreakerOpen,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := betaStore()
			store.fail = tt.fail
			counters := &resolver.Counters{}
			res := newResolver(t, store, &resolver.Options{Observer: counters})

			for range calls {
				lookups := []segment.Lookup{lk(segBeta, idAlice)}

				require.Error(t, res.Contains(context.Background(), lookups))
				assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
			}

			status := res.Status().Segments[segBeta]

			assert.Equal(t, tt.wantFailed, counters.Snapshot().Failed)
			assert.Equal(t, tt.wantFailures, status.Failures)
			assert.Equal(t, tt.wantBreaker, status.Breaker)

			if tt.wantBreaker == resolver.BreakerOpen {
				return
			}

			// nothing was cached: the store is asked again, and it now answers
			store.fail = nil
			lookups := []segment.Lookup{lk(segBeta, idAlice)}

			require.NoError(t, res.Contains(context.Background(), lookups))
			assert.Equal(t, []segment.State{segment.Member}, states(lookups))
		})
	}
}
