package resolver_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

const (
	segHeld   = "held"   // the call waits for it until the caller leaves
	segLeft   = "left"   // the store ended its call because its caller left
	segBroken = "broken" // the store failed its call
)

// modeStore answers by the name of the segment, when the gate of that segment opens: segHeld answers, segLeft ends as
// cancelled, segBroken fails.
type modeStore struct {
	segment.NoCapabilities

	gates map[string]chan struct{}
}

func (s *modeStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	name := lookups[0].Segment

	select {
	case <-s.gates[name]:
	case <-ctx.Done():
	}

	switch name {
	case segLeft:
		return fmt.Errorf("store: canceled: %w", context.Canceled)
	case segBroken:
		return errStore
	}

	return nil
}

// joinerObserver records what the observer says of the call that joined the calls of others (the only one that
// coalesced lookups).
type joinerObserver struct {
	*resolver.Counters

	reasons map[string]resolver.Reason
	mu      sync.Mutex
	failed  bool
}

func (o *joinerObserver) ObserveSegment(seg resolver.SegmentObservation) {
	o.Counters.ObserveSegment(seg)

	if seg.Coalesced == 0 {
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	o.reasons[seg.Segment] = seg.Failure
}

func (o *joinerObserver) ObserveCall(call resolver.CallObservation) {
	o.Counters.ObserveCall(call)

	if call.Coalesced == 0 {
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	o.failed = call.Failed
}

// A caller that leaves while the others of its lookups are waiting keeps what happened to the lookups that were done:
// a call that the store ended because its caller left is no failure of the store, wherever it comes in the call (done
// before the lookup that the caller leaves, or after it), and a failure of the store stays one. The reason of each
// segment says what happened to it.
func TestACallerThatLeavesCountsOnlyTheFailuresOfTheStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		order       []string
		wantReasons map[string]resolver.Reason
		wantFailed  bool
	}{
		{
			name:        "cancelled before the lookup the caller leaves",
			order:       []string{segLeft, segHeld},
			wantReasons: map[string]resolver.Reason{segLeft: resolver.ReasonWaiting, segHeld: resolver.ReasonWaiting},
		},
		{
			name:        "cancelled after the lookup the caller leaves",
			order:       []string{segHeld, segLeft},
			wantReasons: map[string]resolver.Reason{segLeft: resolver.ReasonWaiting, segHeld: resolver.ReasonWaiting},
		},
		{
			name:        "failed before the lookup the caller leaves",
			order:       []string{segBroken, segHeld},
			wantFailed:  true,
			wantReasons: map[string]resolver.Reason{segBroken: resolver.ReasonStore, segHeld: resolver.ReasonWaiting},
		},
		{
			name:        "failed after the lookup the caller leaves",
			order:       []string{segHeld, segBroken},
			wantFailed:  true,
			wantReasons: map[string]resolver.Reason{segBroken: resolver.ReasonStore, segHeld: resolver.ReasonWaiting},
		},
		{
			name:        "cancelled and failed",
			order:       []string{segLeft, segHeld, segBroken},
			wantFailed:  true,
			wantReasons: map[string]resolver.Reason{
				segLeft: resolver.ReasonWaiting, segBroken: resolver.ReasonStore, segHeld: resolver.ReasonWaiting,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store := &modeStore{gates: map[string]chan struct{}{}}
				for _, name := range []string{segHeld, segLeft, segBroken} {
					store.gates[name] = make(chan struct{})
				}

				obs := &joinerObserver{Counters: &resolver.Counters{}, reasons: map[string]resolver.Reason{}}
				res := newResolver(t, store, &resolver.Options{Observer: obs})

				// other callers have a call to the store in flight for each segment; the caller of the test joins them
				var wg sync.WaitGroup

				for _, name := range tt.order {
					wg.Go(func() { _ = res.Contains(t.Context(), []segment.Lookup{lk(name, idAlice)}) })
				}

				synctest.Wait()

				lookups := make([]segment.Lookup, len(tt.order))
				for i, name := range tt.order {
					lookups[i] = lk(name, idAlice)
				}

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				flight, err := res.Begin(ctx, lookups)
				require.NoError(t, err)
				require.NotNil(t, flight)

				for _, name := range tt.order {
					if name != segHeld {
						close(store.gates[name]) // the call of the segment ends
					}
				}

				synctest.Wait()

				cancel() // the caller leaves, while the call of segHeld still waits

				require.ErrorIs(t, flight.Wait(ctx), resolver.ErrWaiting)
				close(store.gates[segHeld])
				wg.Wait()

				obs.mu.Lock()
				defer obs.mu.Unlock()

				assert.Equal(t, tt.wantFailed, obs.failed)
				assert.Equal(t, tt.wantReasons, obs.reasons)
			})
		})
	}
}
