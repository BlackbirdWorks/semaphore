package resolver_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// hungExistsStore answers the lookups at once (Member for the segment segOther, Unknown for any other, so the
// resolver asks Exists) and never returns from Exists until it is released, whatever its context says.
type hungExistsStore struct {
	segment.NoCapabilities

	gate     chan struct{}
	entered  chan struct{}
	calls    []string
	mu       sync.Mutex
	once     sync.Once
	existsOf atomic.Int64
}

func (s *hungExistsStore) Contains(_ context.Context, lookups []segment.Lookup) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range lookups {
		s.calls = append(s.calls, lookups[i].Segment+":"+lookups[i].ID)

		if lookups[i].Segment == segOther {
			lookups[i].State = segment.Member
		}
	}

	return nil
}

func (s *hungExistsStore) Exists(
	_ context.Context,
	names []string,
) ([]segment.State, error) { //nolint:unparam // the interface returns an error
	s.existsOf.Add(1)

	select {
	case s.entered <- struct{}{}:
	default:
	}

	<-s.gate

	return make([]segment.State, len(names)), nil
}

// Release lets the checks that are stuck return; newResolver calls it before it shuts the resolver down.
func (s *hungExistsStore) Release() { s.once.Do(func() { close(s.gate) }) }

func (s *hungExistsStore) callList() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.calls...)
}

// Only the existence check has a deadline that has passed when it starts (the call timeout of the lookups is the
// default): the membership lookups are never overdue, the test waits on the overdue count, not on time.
func TestAHungExistenceCheckIsOnePerSegment(t *testing.T) {
	t.Parallel()

	const (
		wantExistsCalls = 1
		wantOverdue     = 1
	)

	store := &hungExistsStore{gate: make(chan struct{}), entered: make(chan struct{}, 1)}
	// the threshold is below the number of lookups: one overdue check for each lookup would refuse the last ones;
	// the deadline of the check has passed when it starts, the call timeout of the lookups is the default
	res := newResolver(t, store, &resolver.Options{
		MaxOverdue: 2, ExistsTimeout: time.Nanosecond,
		Default: resolver.SegmentOptions{NoCache: true, NoBreaker: true},
	})

	ids := []string{"a", "b", "c", "d", "e"}
	wantCalls := make([]string, 0, len(ids)+1)

	for i, id := range ids {
		lookups := []segment.Lookup{{Segment: segBeta, ID: id}}

		require.NoError(t, res.Contains(context.Background(), lookups), "lookup %d", i)
		assert.Equal(t, []segment.State{segment.Unknown}, []segment.State{lookups[0].State})

		if i == 0 {
			var reached struct{}

			receive(t, store.entered, &reached, "the first check never reached the store")
		}

		// only the worker stuck in the first check is left: the check of this lookup was skipped or has finished
		require.Eventually(t, func() bool { return res.Status().Running == 1 }, eventuallyWait, eventuallyTick)

		wantCalls = append(wantCalls, segBeta+":"+id)
	}

	require.Eventually(t, func() bool { return res.Status().Overdue == wantOverdue }, eventuallyWait, eventuallyTick)
	assert.Equal(t, int64(wantExistsCalls), store.existsOf.Load(), "one check in flight for the segment")

	// an unrelated segment is not refused: nothing but one check is overdue
	other := []segment.Lookup{{Segment: segOther, ID: idAlice}}

	require.NoError(t, res.Contains(context.Background(), other))
	assert.Equal(t, []segment.State{segment.Member}, []segment.State{other[0].State})
	assert.Equal(t, wantOverdue, res.Status().Overdue)
	assert.Equal(t, append(wantCalls, segOther+":"+idAlice), store.callList())
}

// Capabilities states the behaviour of the fake.
func (x *hungExistsStore) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: x}
}
