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

// The duration of an observation is elapsed time: the system clock set back an hour during the call while five seconds
// pass gives 5s.
func TestObservation_DurationIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		rec := &recorder{}
		prov := newProvider(t, &fakeStore{exec: func(context.Context) error {
			control.StepWall(-time.Hour)
			control.StepElapsed(5 * time.Second)

			return errDial
		}}, &redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Segments:   twoSegments(),
			Observer:   rec,
		})

		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})

		got := rec.all()
		require.Len(t, got, 1)
		assert.Equal(t, 5*time.Second, got[0].Duration)
	})
}
