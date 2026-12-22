package redissegment_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestContainsObservesTheDurationOfTheCall runs alone with a clock that it drives: the store takes the time the test
// steps while the call is in it, and the observation and the counters report exactly that.
func TestContainsObservesTheDurationOfTheCall(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		const took = 7 * time.Millisecond

		rec := &recorder{}
		counters := &redissegment.Counters{}
		store := &fakeStore{exec: func(context.Context) error {
			control.StepElapsed(took)

			return nil
		}}
		prov := newProvider(t, store, &redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Segments:   twoSegments(),
			Observer:   multi{rec, counters},
		})

		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})

		got := rec.all()
		require.Len(t, got, 1)
		assert.Equal(t, took, got[0].Duration)
		assert.Equal(t, took, counters.Snapshot().Duration)
	})
}
