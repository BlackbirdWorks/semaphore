package resolver_test

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// delayStore answers every lookup as a member after a delay on the clock of the bubble. A store that honours its
// context returns the error of the context when that ends first, and one that sets its own deadline at the same bound
// (as the Valkey provider does with its lookupTimeout) returns that deadline error. A deaf store answers late.
type delayStore struct {
	delay time.Duration
	// ownBound is the deadline the store sets itself, zero for none.
	ownBound time.Duration
	deaf     bool
}

// boundRun is what `runs` lookups of one id got from a store: the answers, the timeouts, and the reasons that the
// resolver gave for the segment of each call.
type boundRun struct {
	reasons  [resolver.ReasonCount]int
	answered int
	timedOut int
	calls    int
}

func (*delayStore) Capabilities() segment.Capabilities { return segment.Capabilities{} }

func (s *delayStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	callCtx := ctx

	if s.ownBound > 0 {
		var cancel context.CancelFunc

		callCtx, cancel = context.WithTimeout(ctx, s.ownBound)
		defer cancel()
	}

	timer := time.NewTimer(s.delay)
	defer timer.Stop()

	if s.deaf {
		<-timer.C
	} else {
		select {
		case <-timer.C:
		case <-callCtx.Done():
			return fmt.Errorf("store call: %w", callCtx.Err())
		}
	}

	for i := range lookups {
		lookups[i].State = segment.Member
	}

	return nil
}

// askAtTheBound asks the store `runs` times, one lookup at a time, and counts what came back.
func askAtTheBound(t *testing.T, store *delayStore, bound time.Duration, runs int) boundRun {
	t.Helper()

	rec := &segRecorder{}
	res := newResolver(t, store, &resolver.Options{
		CallTimeout: bound,
		MaxOverdue:  runs,
		Observer:    rec,
		Default:     resolver.SegmentOptions{NoCache: true, BreakerFailures: runs * 2},
	})

	var out boundRun

	for range runs {
		lookups := []segment.Lookup{lk(segBeta, idAlice)}
		err := res.Contains(context.Background(), lookups)

		if lookups[0].State == segment.Member {
			require.NoError(t, err)

			out.answered++
		} else {
			require.Error(t, err)
			assert.Equal(t, segment.Unknown, lookups[0].State)

			out.timedOut++
		}

		synctest.Wait()
	}

	_, segs := rec.observed()
	out.calls = len(segs)

	for _, seg := range segs {
		out.reasons[seg.Failure]++
	}

	return out
}

// A store that answers at the bound, a millisecond before it or after it, in every way a store can: the answer is
// either the member state or the unknown state with the reason timeout. A timed out lookup never counts as another
// reason (waiting, store), and no lookup is counted twice.
func TestResolver_Contains_ABoundThatRacesTheStoreAnswersOneWay(t *testing.T) {
	t.Parallel()

	const (
		bound     = 10 * time.Millisecond
		deafBound = bound + resolver.DefaultWaitGrace
		runs      = 2000
	)

	tests := []struct {
		name  string
		store delayStore
		// mayAnswer is true when the answer may come in time, mustTimeOut when it cannot.
		mayAnswer   bool
		mustTimeOut bool
	}{
		{name: "honours its context, 1 ms before", store: delayStore{delay: bound - time.Millisecond}, mayAnswer: true},
		{name: "honours its context, at the bound", store: delayStore{delay: bound}, mayAnswer: true},
		{
			name:        "honours its context, 1 ms after",
			store:       delayStore{delay: bound + time.Millisecond},
			mustTimeOut: true,
		},
		{
			name:      "own deadline at the bound, 1 ms before",
			store:     delayStore{delay: bound - time.Millisecond, ownBound: bound},
			mayAnswer: true,
		},
		{name: "own deadline at the bound, at it", store: delayStore{delay: bound, ownBound: bound}, mayAnswer: true},
		{
			name:        "own deadline at the bound, 1 ms after",
			store:       delayStore{delay: bound + time.Millisecond, ownBound: bound},
			mustTimeOut: true,
		},
		{
			name:      "deaf, 1 ms before",
			store:     delayStore{delay: deafBound - time.Millisecond, deaf: true},
			mayAnswer: true,
		},
		{name: "deaf, at the bound", store: delayStore{delay: deafBound, deaf: true}, mayAnswer: true},
		{
			name:        "deaf, 1 ms after",
			store:       delayStore{delay: deafBound + time.Millisecond, deaf: true},
			mustTimeOut: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				got := askAtTheBound(t, &tt.store, bound, runs)

				var other int

				for reason, n := range got.reasons {
					if resolver.Reason(reason) != resolver.ReasonNone &&
						resolver.Reason(reason) != resolver.ReasonTimeout {
						other += n
					}
				}

				assert.Equal(t, runs, got.calls, "one observation of the segment for each call: none is counted twice")
				assert.Equal(t, got.answered, got.reasons[resolver.ReasonNone], "an answered lookup has no reason")
				assert.Equal(t, got.timedOut, got.reasons[resolver.ReasonTimeout], "every unknown lookup is a timeout")
				assert.Zero(t, other, "no lookup is counted as another reason")
				assert.Equal(t, runs, got.answered+got.timedOut)

				if tt.mustTimeOut {
					assert.Equal(t, runs, got.timedOut)
				}

				if !tt.mayAnswer {
					assert.Zero(t, got.answered)
				}
			})
		})
	}
}
