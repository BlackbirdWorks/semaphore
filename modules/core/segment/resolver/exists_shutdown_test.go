package resolver_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// storeCall is what the store's Shutdown saw of its context.
type storeCall struct {
	deadline time.Time
	hasLimit bool
}

// stoppedByContext is a store whose Shutdown returns when its context ends or when the test releases it; it reports
// the deadline of the context it was given.
type stoppedByContext struct {
	*fakeStore

	entered chan storeCall
	release chan struct{}
	stopped chan struct{}
	once    sync.Once
}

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

// farDeadline is a deadline that no run of the tests reaches: a caller's context ends only when the test cancels it,
// so no timer decides the outcome. It is also an exact value to assert on.
func farDeadline() time.Time { return time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC) }

// bubbleStart is the instant at which the clock of a [synctest] bubble starts: the context of the store's Shutdown
// runs on it, so its deadline is that instant plus the time that the resolver leaves to the store.
func bubbleStart() time.Time { return time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC) }

// resolverNow is the instant that the clock of the resolver reports in the test of the shutdown grace: a large, odd
// offset (26 h 17 min 3 s) from the clock of the bubble. The resolver counts the grace from its own clock at the
// first call and at the store's start (the same instant: the grace is left whole), while a clock read from
// [time.Now] in either place would be off by the offset and move the deadline by it.
func resolverNow() time.Time { return time.Date(2000, 1, 2, 2, 17, 3, 0, time.UTC) }

// newStoppedByContext returns the store; its Shutdown is released when the test ends, so a failed assertion leaves
// nothing waiting.
func newStoppedByContext(t *testing.T) *stoppedByContext {
	t.Helper()

	store := &stoppedByContext{
		fakeStore: betaStore(),
		entered:   make(chan storeCall, 1),
		release:   make(chan struct{}),
		stopped:   make(chan struct{}),
	}
	t.Cleanup(store.open)

	return store
}

func (s *stoppedByContext) Shutdown(ctx context.Context) error {
	defer close(s.stopped)

	deadline, ok := ctx.Deadline()
	s.entered <- storeCall{deadline: deadline, hasLimit: ok}

	select {
	case <-ctx.Done():
		return fmt.Errorf("context: %w", ctx.Err())
	case <-s.release:
		return nil
	}
}

// Capabilities states the behaviour of the fake.
func (s *stoppedByContext) Capabilities() segment.Capabilities {
	return segment.Capabilities{Shutdowner: s}
}

func (s *stoppedByContext) open() { s.once.Do(func() { close(s.release) }) }

// receive stores into out what arrives on ch, or fails the test after the failure bound with msg.
func receive[T any](t *testing.T, ch <-chan T, out *T, msg string) {
	t.Helper()

	select {
	case *out = <-ch:
	case <-time.After(eventuallyWait):
		require.FailNow(t, msg)
	}
}

func TestTheShutdownOfTheStoreEndsAtTheFirstDeadlinePlusTheGrace(t *testing.T) {
	t.Parallel()

	const grace = 200 * time.Millisecond

	tests := []struct {
		wantErr error
		// callerContext makes the context of the Shutdown call
		callerContext func() (context.Context, context.CancelFunc)
		name          string
		wantCall      storeCall
		// endCaller ends the context of the caller once the store has been reached
		endCaller bool
	}{
		{
			name: "a caller with a deadline",
			callerContext: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), farDeadline())
			},
			endCaller: true,
			wantErr:   resolver.ErrShutdown,
			wantCall:  storeCall{hasLimit: true, deadline: farDeadline().Add(grace)},
		},
		{
			name: "a caller whose context ended before the call and nothing is in flight",
			callerContext: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithDeadline(context.Background(), farDeadline())
				cancel()

				return ctx, cancel
			},
			wantErr:  resolver.ErrShutdown,
			wantCall: storeCall{hasLimit: true, deadline: farDeadline().Add(grace)},
		},
		{
			name:          "a caller without a deadline",
			callerContext: func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) },
			// the caller has no deadline: the store's deadline is the grace after the call, counted on the clock of
			// the resolver and run on the clock of the bubble
			wantErr:  context.DeadlineExceeded,
			wantCall: storeCall{hasLimit: true, deadline: bubbleStart().Add(grace)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// in a bubble the grace of the caller without a deadline runs on the fake clock: no real wait, and the
			// deadline of the store's context is an exact instant
			synctest.Test(t, func(t *testing.T) {
				runShutdownGraceRow(t, tt.callerContext, tt.endCaller, tt.wantErr, tt.wantCall, grace)
			})
		})
	}
}

func runShutdownGraceRow(
	t *testing.T,
	callerContext func() (context.Context, context.CancelFunc),
	endCaller bool,
	wantErr error,
	wantCall storeCall,
	grace time.Duration,
) {
	t.Helper()

	store := newStoppedByContext(t)

	res, err := resolver.New(store, &resolver.Options{
		ShutdownGrace: grace,
		Now:           resolverNow,
	})
	require.NoError(t, err)

	label := "shutdown-grace-" + t.Name() // unique: the goroutine of the store inherits it from this one

	ctx, cancel := callerContext()
	defer cancel()

	done := make(chan error, 1)

	go pprof.Do(ctx, pprof.Labels("test", label), func(ctx context.Context) {
		done <- res.Shutdown(ctx)
	})

	// the store is reached whatever the context of the caller: its Shutdown must not be skipped
	var call storeCall

	receive(t, store.entered, &call, "the store's Shutdown was never called")

	assert.Equal(t, wantCall, storeCall{hasLimit: call.hasLimit, deadline: call.deadline.UTC()})

	if endCaller {
		cancel()
	}

	var shutdownErr error

	receive(t, done, &shutdownErr, "Shutdown did not end: the store is not bounded")
	require.ErrorIs(t, shutdownErr, wantErr)

	store.open()

	var stopped struct{}

	receive(t, store.stopped, &stopped, "the shutdown of the store never ended")

	require.Eventually(t, func() bool {
		var dump bytes.Buffer

		//nolint:errcheck // in-memory buffer write never fails
		_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

		return !bytes.Contains(dump.Bytes(), []byte(label))
	}, eventuallyWait, eventuallyTick, "no goroutine of the shutdown is left")
}

func TestTheShutdownBoundOfTheStoreIsFixedByTheFirstCallWhoeverRunsIt(t *testing.T) {
	t.Parallel()

	const grace = 20 * time.Millisecond

	store := newStoppedByContext(t)
	entered := store.Hang()

	res, err := resolver.New(store, &resolver.Options{ShutdownGrace: grace})
	require.NoError(t, err)

	lookupDone := make(chan error, 1)

	go func() { lookupDone <- res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}) }()

	var reached struct{}

	receive(t, entered, &reached, "the lookup never reached the store")

	// the first call has a deadline and leaves while the lookup is still in flight
	first, cancel := context.WithDeadline(context.Background(), farDeadline())
	cancel()

	require.ErrorIs(t, res.Shutdown(first), resolver.ErrShutdown)

	// the second call, with no deadline, drains and reaches the store's Shutdown: the bound is still the first one
	store.Release()

	var lookupErr error

	receive(t, lookupDone, &lookupErr, "the lookup did not end")
	require.NoError(t, lookupErr)

	secondDone := make(chan error, 1)

	go func() { secondDone <- res.Shutdown(context.Background()) }()

	var call storeCall

	receive(t, store.entered, &call, "the second Shutdown never reached the store")
	assert.True(t, call.hasLimit)
	assert.Equal(t, farDeadline().Add(grace), call.deadline)

	store.open()

	var secondErr error

	receive(t, secondDone, &secondErr, "the second Shutdown did not end")
	require.NoError(t, secondErr)
}

// A Shutdown with nothing in flight starts no goroutine of its own: the dump of the goroutines, taken as soon as it
// returns, has none under its label (no wait, no polling).
func TestShutdownWithNothingInFlightLeavesNoGoroutine(t *testing.T) {
	t.Parallel()

	res, err := resolver.New(betaStore(), &resolver.Options{})
	require.NoError(t, err)

	label := "shutdown-idle-" + t.Name() // unique: a goroutine started by Shutdown inherits it

	var shutdownErr error

	pprof.Do(t.Context(), pprof.Labels("test", label), func(ctx context.Context) {
		shutdownErr = res.Shutdown(ctx)
	})

	require.NoError(t, shutdownErr)

	var dump bytes.Buffer

	require.NoError(t, pprof.Lookup("goroutine").WriteTo(&dump, 1))
	assert.NotContains(t, dump.String(), label, "no goroutine of the resolver is left")
}

// The grace of a first call without a deadline is counted from that call, whatever the time that the drain takes
// before the store's Shutdown starts: the clock of the resolver moves while the first call waits for the drain.
func TestResolver_Shutdown_GraceCountsFromTheFirstCall(t *testing.T) {
	t.Parallel()

	const (
		grace   = time.Hour
		drained = 30 * time.Minute
		slack   = time.Minute // what the real time may take between the two reads of the deadline
	)

	clk := newStepClock()
	store := newStoppedByContext(t)
	entered := store.Hang()

	res, err := resolver.New(store, &resolver.Options{ShutdownGrace: grace, Now: clk.Now})
	require.NoError(t, err)

	lookupDone := make(chan error, 1)

	go func() { lookupDone <- res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}) }()

	var reached struct{}

	receive(t, entered, &reached, "the lookup never reached the store")

	// the first call has no deadline and leaves at once, with the lookup still in flight
	gone, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, res.Shutdown(gone), resolver.ErrShutdown)

	clk.Advance(drained)
	store.Release()

	var lookupErr error

	receive(t, lookupDone, &lookupErr, "the lookup did not end")
	require.NoError(t, lookupErr)

	secondDone := make(chan error, 1)

	go func() { secondDone <- res.Shutdown(context.Background()) }()

	var call storeCall

	receive(t, store.entered, &call, "the second Shutdown never reached the store")
	require.True(t, call.hasLimit)

	left := time.Until(call.deadline)

	assert.LessOrEqual(t, left, grace-drained, "the grace is not counted again from the second call")
	assert.Greater(t, left, grace-drained-slack, "the grace that is left is the rest of the first one")

	store.open()

	var secondErr error

	receive(t, secondDone, &secondErr, "the second Shutdown did not end")
	require.NoError(t, secondErr)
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
) ([]segment.State, error) {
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

// Capabilities states the behaviour of the fake.
func (s *hungExistsStore) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: s}
}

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
