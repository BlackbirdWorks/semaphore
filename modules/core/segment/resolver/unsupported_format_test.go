package resolver_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

type formatObserver struct {
	reasons []resolver.Reason
}

func (*formatObserver) ObserveCall(resolver.CallObservation) {}

func (o *formatObserver) ObserveSegment(obs resolver.SegmentObservation) {
	if obs.Failure != resolver.ReasonNone {
		o.reasons = append(o.reasons, obs.Failure)
	}
}

func (*formatObserver) ObserveBreaker(resolver.BreakerEvent) {}

func (*formatObserver) ObserveStoreFailure() {}

func TestResolver_SetUnsupportedFormat(t *testing.T) {
	t.Parallel()

	const memberAda = "ada"

	obs := &formatObserver{}
	store := segmenttest.NewMemorySource(map[string][]string{
		segAlphaName: {memberAda},
	})

	res, err := resolver.New(store, &resolver.Options{
		Observer: obs,
		Segments: map[string]resolver.SegmentOptions{
			segAlphaName: {BreakerFailures: 1, TTL: time.Minute},
		},
	})
	require.NoError(t, err)

	// Warm the LRU cache first.
	lookups := []segment.Lookup{{Segment: segAlphaName, ID: memberAda}}
	require.NoError(t, res.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, 1, store.Calls(segmenttest.OpContains))

	// Marking unsupported clears cache and returns Unknown with ReasonUnsupportedFormat without calling store or breaker.
	res.SetUnsupportedFormat(segAlphaName, true)

	lookups = []segment.Lookup{{Segment: segAlphaName, ID: "ada"}}
	require.NoError(t, res.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Unknown, lookups[0].State)
	assert.Equal(t, 1, store.Calls(segmenttest.OpContains), "must not call store while unsupported")
	assert.Equal(t, []resolver.Reason{resolver.ReasonUnsupportedFormat}, obs.reasons)

	status := res.Status().Segments[segAlphaName]
	assert.True(t, status.UnsupportedFormat)
	assert.Equal(t, resolver.BreakerClosed, status.Breaker)
	assert.Zero(t, status.Entries)
	assert.False(t, status.Held)

	// Restoring supported format resumes normal lookups.
	res.SetUnsupportedFormat(segAlphaName, false)

	lookups = []segment.Lookup{{Segment: segAlphaName, ID: "ada"}}
	require.NoError(t, res.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, 2, store.Calls(segmenttest.OpContains))
	assert.False(t, res.Status().Segments[segAlphaName].UnsupportedFormat)
}
