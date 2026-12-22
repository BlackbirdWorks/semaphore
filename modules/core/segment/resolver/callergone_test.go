package resolver_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

const (
	segHeld   = "held"   // the call waits for it until the caller leaves
	segHeld2  = "held2"  // the same, after the lookup that the caller leaves: its flight is still waiting
	segDeaf   = "deaf"   // the store ignores the context of the call: the call is past its deadline and still not done
	segLeft   = "left"   // the store ended its call because its caller left
	segBroken = "broken" // the store failed its call
)

// callTimeout is the deadline of the shared calls of the store in these tests.
const callTimeout = 2 * time.Second

// modeStore answers by the name of the segment, when the gate of that segment opens: segHeld answers, segLeft ends as
// cancelled, segBroken fails.
type modeStore struct {
	segment.NoCapabilities

	gates map[string]chan struct{}
}

// joinerObserver records the reason of each segment for the call that joined the calls of others (the only one that
// coalesced lookups).
type joinerObserver struct {
	*resolver.Counters

	reasons map[string]resolver.Reason
	mu      sync.Mutex
}

func (s *modeStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	name := lookups[0].Segment

	if name == segDeaf {
		<-s.gates[name] // a store call that does not honour its context

		return nil
	}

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

func (o *joinerObserver) ObserveSegment(seg resolver.SegmentObservation) {
	o.Counters.ObserveSegment(seg)

	if seg.Coalesced == 0 {
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	o.reasons[seg.Segment] = seg.Failure
}

// leave runs a caller whose lookups join the calls of other callers, one for each name, and leaves while the call of
// segHeld still waits, after the others ended. It returns the observer of the segments.
func leave(t *testing.T, order []string) (*joinerObserver, *resolver.Counters) {
	t.Helper()

	store := &modeStore{gates: map[string]chan struct{}{}}
	for _, name := range []string{segHeld, segHeld2, segLeft, segBroken, segDeaf} {
		store.gates[name] = make(chan struct{})
	}

	counters := &resolver.Counters{}
	obs := &joinerObserver{Counters: counters, reasons: map[string]resolver.Reason{}}
	res := newResolver(t, store, &resolver.Options{Observer: obs, CallTimeout: callTimeout})

	// other callers have a call to the store in flight for each segment; the caller of the test joins them
	var wg sync.WaitGroup

	// the call of the segment that ignores its context starts first, so that it passes its deadline before the others
	if slices.Contains(order, segDeaf) {
		//nolint:errcheck // test checks state or concurrency; return error not under test
		wg.Go(func() { _ = res.Contains(t.Context(), []segment.Lookup{lk(segDeaf, idAlice)}) })
		synctest.Wait()
		time.Sleep(callTimeout * 4 / 5)
	}

	for _, name := range order {
		if name != segDeaf {
			//nolint:errcheck // test checks state or concurrency; return error not under test
			wg.Go(func() { _ = res.Contains(t.Context(), []segment.Lookup{lk(name, idAlice)}) })
		}
	}

	synctest.Wait()

	lookups := make([]segment.Lookup, len(order))
	for i, name := range order {
		lookups[i] = lk(name, idAlice)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	flight, err := res.Begin(ctx, lookups)
	require.NoError(t, err)
	require.NotNil(t, flight)

	for _, name := range order {
		if name != segHeld && name != segHeld2 && name != segDeaf {
			close(store.gates[name]) // the call of the segment ends
		}
	}

	synctest.Wait()

	if slices.Contains(order, segDeaf) {
		time.Sleep(callTimeout / 2) // the call of segDeaf passes its deadline, the call of segHeld has time left
	}

	cancel() // the caller leaves, while the calls of segHeld (and the ones after it) still wait

	require.ErrorIs(t, flight.Wait(ctx), resolver.ErrWaiting)
	close(store.gates[segHeld])
	close(store.gates[segHeld2])
	close(store.gates[segDeaf])
	wg.Wait()

	return obs, counters
}

// A caller that leaves while the others of its lookups are waiting keeps what happened to the lookups that were done:
// a call that the store ended because its caller left is no failure of the store, wherever it comes in the call (done
// before the lookup that the caller leaves, or after it), and a failure of the store stays one. The reason of each
// segment says what happened to it.
func TestACallerThatLeavesCountsOnlyTheFailuresOfTheStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantReasons map[string]resolver.Reason
		name        string
		order       []string
		wantFailed  uint64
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
			wantFailed:  2, // the call that failed, and the one that joined it
			wantReasons: map[string]resolver.Reason{segBroken: resolver.ReasonStore, segHeld: resolver.ReasonWaiting},
		},
		{
			name:        "failed after the lookup the caller leaves",
			order:       []string{segHeld, segBroken},
			wantFailed:  2, // the call that failed, and the one that joined it
			wantReasons: map[string]resolver.Reason{segBroken: resolver.ReasonStore, segHeld: resolver.ReasonWaiting},
		},
		{
			name:  "the next lookup is still waiting",
			order: []string{segHeld, segHeld2},
			wantReasons: map[string]resolver.Reason{
				segHeld: resolver.ReasonWaiting, segHeld2: resolver.ReasonWaiting,
			},
		},
		{
			name:       "the next lookup is past its own deadline",
			order:      []string{segHeld, segDeaf},
			wantFailed: 2, // the call that timed out, and the one that joined it
			wantReasons: map[string]resolver.Reason{
				segHeld: resolver.ReasonWaiting, segDeaf: resolver.ReasonTimeout,
			},
		},
		{
			name:       "cancelled and failed",
			order:      []string{segLeft, segHeld, segBroken},
			wantFailed: 2, // the call that failed, and the one that joined it
			wantReasons: map[string]resolver.Reason{
				segLeft: resolver.ReasonWaiting, segBroken: resolver.ReasonStore, segHeld: resolver.ReasonWaiting,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				obs, counters := leave(t, tt.order)

				obs.mu.Lock()
				defer obs.mu.Unlock()

				assert.Equal(t, tt.wantFailed, counters.Snapshot().Failed)
				assert.Equal(t, tt.wantReasons, obs.reasons)
			})
		})
	}
}
