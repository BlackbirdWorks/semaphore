package resolver_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// A call that every cache answers, and a call that an open breaker refuses, have no flight to wait for: Begin returns
// no handle and the result of the call, so the caller starts no wait for them. A call with a lookup that goes to the
// store returns a handle, and Wait gives the answer.
func TestResolver_Begin_HandleOnlyForAFlight(t *testing.T) {
	t.Parallel()

	t.Run("a refusal of an open breaker", func(t *testing.T) {
		t.Parallel()

		store := betaStore()
		store.Fail()

		res := newResolver(t, store, &resolver.Options{
			Now: newStepClock().Now, Default: resolver.SegmentOptions{BreakerFailures: 1, NoCache: true},
		})

		require.ErrorIs(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}), errStore)

		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		inflight, err := res.Begin(context.Background(), lookups)

		require.ErrorIs(t, err, resolver.ErrCircuitOpen)
		assert.Nil(t, inflight, "nothing to wait for")
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	})

	t.Run("a lookup for the store", func(t *testing.T) {
		t.Parallel()

		res := newResolver(t, betaStore(), &resolver.Options{})
		lookups := []segment.Lookup{lk(segBeta, idAlice)}

		inflight, err := res.Begin(context.Background(), lookups)
		require.NoError(t, err)
		require.NotNil(t, inflight)
		require.NoError(t, inflight.Wait(context.Background()))
		assert.Equal(t, []segment.State{segment.Member}, states(lookups))

		again := []segment.Lookup{lk(segBeta, idAlice)}
		inflight, err = res.Begin(context.Background(), again)

		require.NoError(t, err)
		assert.Nil(t, inflight, "the cache answered")
		assert.Equal(t, []segment.State{segment.Member}, states(again))
	})
}
