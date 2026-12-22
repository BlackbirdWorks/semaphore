package resolver_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

const (
	segGamma = "gamma"
	segOther = "other"
)

const (
	evInit     = "init"
	evExists   = "exists"
	evShutdown = "shutdown"
	nameInit   = "Init"
	nameExists = "Exists"
)

const (
	segSlow = "slow"
	segBad  = "bad"
)

var errLeaky = errors.New(
	"dial tcp 10.9.8.7:6379: AUTH failed password=" + testsecret.Decode(
		"aHVudGVyMg==",
	) + " key=semaphore:segment:{vault} id=secret-id-42 AKIA-secret",
)

// segRecorder keeps the observations of the calls in order.
type segRecorder struct {
	segments []resolver.SegmentObservation
	calls    []resolver.CallObservation
	counters resolver.Counters
	mu       sync.Mutex
}

// answersThenPanics sets an answer and then panics: the engine does not trust a provider that panicked.
type answersThenPanics struct{ segment.NoCapabilities }

// leakyLifecycle is a store whose Init and Exists fail with a message that holds secrets.
type leakyLifecycle struct {
	*fakeStore
}

// blockingShutdown is a store whose Shutdown waits for a gate.
type blockingShutdown struct {
	*fakeStore

	entered chan struct{}
	release chan struct{}
}

// gatedExists answers Exists, like existsStore, but only once its gate opens (it ignores its context).
type gatedExists struct {
	existsStore

	gate    chan struct{}
	entered chan struct{}
}

// panicky is a store that panics in the method that it is told to.
type panicky struct {
	*fakeStore

	panicIn string
}

// routedStore holds the lookups of the segment segSlow until its gate opens, and fails the ones of segBad when its gate
// opens.
type routedStore struct {
	segment.NoCapabilities

	slowGate chan struct{}
	badGate  chan struct{}
	entered  chan string
}

// failureHook counts the calls and runs a hook when a call failed.
type failureHook struct {
	*resolver.Counters

	onFailed func()
}

type panicBreakerObserver struct {
	resolver.Observer

	panicOnSegment string
	panicOnState   resolver.BreakerState
}

// Snapshot returns the totals of the observed calls.
func (r *segRecorder) Snapshot() resolver.Stats { return r.counters.Snapshot() }

func (r *segRecorder) ObserveBreaker(ev resolver.BreakerEvent) { r.counters.ObserveBreaker(ev) }

func (r *segRecorder) ObserveStoreFailure() { r.counters.ObserveStoreFailure() }

func (r *segRecorder) ObserveCall(obs resolver.CallObservation) { //nolint:gocritic // hugeParam: by value
	r.counters.ObserveCall(obs)

	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = append(r.calls, obs)
}

func (r *segRecorder) ObserveSegment(obs resolver.SegmentObservation) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.segments = append(r.segments, obs)
}

func (r *segRecorder) observed() ([]resolver.CallObservation, []resolver.SegmentObservation) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]resolver.CallObservation{}, r.calls...), append([]resolver.SegmentObservation{}, r.segments...)
}

func TestNothingReachesTheStoreAfterShutdown(t *testing.T) {
	t.Parallel()

	const (
		iterations = 200
		callers    = 4
		perCaller  = 3
	)

	for iteration := range iterations {
		store := betaStore()
		res := newResolver(t, store, &resolver.Options{Default: resolver.SegmentOptions{NoCache: true}})
		start := make(chan struct{})
		errs := make([][]error, callers)

		var wg sync.WaitGroup

		for caller := range callers {
			wg.Go(func() {
				<-start

				for round := range perCaller {
					lookups := []segment.Lookup{lk(segBeta, fmt.Sprintf("id-%d-%d", caller, round))}
					errs[caller] = append(errs[caller], res.Contains(context.Background(), lookups))
				}
			})
		}

		close(start)

		require.NoError(t, res.Shutdown(context.Background()), "iteration %d", iteration)

		reached := len(store.callList())

		wg.Wait()

		assert.Len(
			t,
			store.callList(),
			reached,
			"a call reached the store after Shutdown returned, iteration %d",
			iteration,
		)

		for caller := range callers {
			for _, err := range errs[caller] {
				if err != nil {
					require.ErrorIs(t, err, resolver.ErrClosed)
				}
			}
		}
	}
}

func TestACallerAfterInvalidateDoesNotJoinAnOlderFlight(t *testing.T) {
	t.Parallel()

	store := &fakeStore{data: members(map[string][]string{segBeta: {idAlice}})}
	store.gate = gateFor(t)
	store.entered = make(chan struct{}, 4)
	res := newResolver(t, store, &resolver.Options{})

	var wg sync.WaitGroup

	before := []segment.Lookup{lk(segBeta, idAlice)}
	after := []segment.Lookup{lk(segBeta, idAlice)}

	var beforeErr, afterErr error

	wg.Go(func() { beforeErr = res.Contains(context.Background(), before) })

	<-store.entered // the first call is in the store, with the members as they are now

	store.setData(members(map[string][]string{segBeta: {}})) // the set changes
	res.Invalidate(segBeta)

	wg.Go(func() { afterErr = res.Contains(context.Background(), after) })

	awaitEntered(t, store.entered, store.gate) // the second caller made a call of its own

	close(store.gate)
	wg.Wait()

	require.NoError(t, beforeErr)
	require.NoError(t, afterErr)
	assert.Equal(t, []segment.State{segment.Member}, states(before), "the call that started before keeps its answer")
	assert.Equal(t, []segment.State{segment.NotMember}, states(after), "the caller after Invalidate sees the new set")
	assert.Equal(t, [][]string{{callAlice}, {callAlice}}, store.callList())
	assert.Equal(t, uint64(0), res.Status().Segments[segBeta].Joined)

	cached := []segment.Lookup{lk(segBeta, idAlice)}
	require.NoError(t, res.Contains(context.Background(), cached))
	assert.Equal(t, []segment.State{segment.NotMember}, states(cached), "the stale answer was not cached")
	assert.Len(t, store.callList(), 2)
}

func TestIDsThatCannotBeLookedUp(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", resolver.DefaultMaxIDBytes+1)
	exact := strings.Repeat("b", resolver.DefaultMaxIDBytes)
	trim := map[string]resolver.SegmentOptions{segBeta: {Normalize: resolver.NormalizeTrimLower}}

	tests := []struct {
		name          string
		opts          *resolver.Options
		ids           []string
		wantStates    []segment.State
		wantCalls     [][]string
		wantOversized uint64
		wantInvalid   uint64
	}{
		{
			name:          "one byte over the default is not looked up",
			opts:          &resolver.Options{},
			ids:           []string{long, idAlice},
			wantStates:    []segment.State{segment.NotMember, segment.Member},
			wantCalls:     [][]string{{callAlice}},
			wantOversized: 1,
		},
		{
			name:          "a raw id far over the limit is not looked up even without normalisation",
			opts:          &resolver.Options{},
			ids:           []string{strings.Repeat("a", 3*resolver.DefaultMaxIDBytes)},
			wantStates:    []segment.State{segment.NotMember},
			wantCalls:     [][]string{},
			wantOversized: 1,
		},
		{
			name: "an id that grows when it is lowered is checked at the length that reaches the store",
			opts: &resolver.Options{Segments: trim},
			ids: []string{
				strings.Repeat("\u023a", resolver.DefaultMaxIDBytes/2),
			}, // 2 bytes each, 3 bytes lowered
			wantStates:    []segment.State{segment.NotMember},
			wantCalls:     [][]string{},
			wantOversized: 1,
		},
		{
			name:       "an id that shrinks when it is trimmed is looked up",
			opts:       &resolver.Options{Segments: trim},
			ids:        []string{strings.Repeat(" ", 20) + strings.Repeat("a", resolver.DefaultMaxIDBytes)},
			wantStates: []segment.State{segment.NotMember},
			wantCalls:  [][]string{{"beta:" + strings.Repeat("a", resolver.DefaultMaxIDBytes)}},
		},
		{
			name:       "exactly the default is looked up",
			opts:       &resolver.Options{},
			ids:        []string{exact},
			wantStates: []segment.State{segment.NotMember},
			wantCalls:  [][]string{{"beta:" + exact}},
		},
		{
			name:          "a custom limit",
			opts:          &resolver.Options{MaxIDBytes: 4},
			ids:           []string{idAlice, "bob"},
			wantStates:    []segment.State{segment.NotMember, segment.NotMember},
			wantCalls:     [][]string{{"beta:bob"}},
			wantOversized: 1,
		},
		{
			name:       "trimLower lowers and trims a valid id",
			opts:       &resolver.Options{Segments: trim},
			ids:        []string{"  ALICE ", "Ünï"},
			wantStates: []segment.State{segment.Member, segment.NotMember},
			wantCalls:  [][]string{{callAlice, "beta:ünï"}},
		},
		{
			name:        "trimLower answers an id that is not UTF-8 as not a member and does not send it",
			opts:        &resolver.Options{Segments: trim},
			ids:         []string{"\xff", "AL\xffICE", idAlice},
			wantStates:  []segment.State{segment.NotMember, segment.NotMember, segment.Member},
			wantCalls:   [][]string{{callAlice}},
			wantInvalid: 2,
		},
		{
			name:        "trimLower answers white space as not a member and does not send it",
			opts:        &resolver.Options{Segments: trim},
			ids:         []string{"  ", "\t", idAlice},
			wantStates:  []segment.State{segment.NotMember, segment.NotMember, segment.Member},
			wantCalls:   [][]string{{callAlice}},
			wantInvalid: 2,
		},
		{
			name:       "without normalisation white space is an id like another",
			opts:       &resolver.Options{},
			ids:        []string{"  "},
			wantStates: []segment.State{segment.NotMember},
			wantCalls:  [][]string{{"beta:  "}},
		},
		{
			name:       "without normalisation an id that is not UTF-8 is an id like another",
			opts:       &resolver.Options{},
			ids:        []string{"\xff"},
			wantStates: []segment.State{segment.NotMember},
			wantCalls:  [][]string{{"beta:\xff"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := betaStore()
			rec := &segRecorder{}
			tt.opts.Observer = rec
			res := newResolver(t, store, tt.opts)

			lookups := make([]segment.Lookup, len(tt.ids))
			for i, id := range tt.ids {
				lookups[i] = lk(segBeta, id)
			}

			require.NoError(t, res.Contains(context.Background(), lookups))
			assert.Equal(t, tt.wantStates, states(lookups))
			assert.Equal(t, tt.wantCalls, store.callList())

			again := make([]segment.Lookup, len(tt.ids))
			for i, id := range tt.ids {
				again[i] = lk(segBeta, id)
			}

			require.NoError(t, res.Contains(context.Background(), again))
			assert.Equal(t, tt.wantStates, states(again), "the same answers the second time")
			assert.Equal(
				t,
				tt.wantCalls,
				store.callList(),
				"what was not looked up is never sent later, what was is cached",
			)

			stats := rec.Snapshot()
			assert.Equal(t, tt.wantOversized*2, stats.Oversized)
			assert.Equal(t, tt.wantInvalid*2, stats.Invalid)
		})
	}
}

func TestAStoreThatIgnoresItsContext(t *testing.T) {
	t.Parallel()

	store := betaStore()
	store.gate = gateFor(t)
	store.entered = make(chan struct{}, 4)
	store.deaf = true
	res := newResolver(t, store, &resolver.Options{CallTimeout: time.Nanosecond})

	lookups := []segment.Lookup{lk(segBeta, idAlice)}
	err := res.Contains(context.Background(), lookups)

	require.ErrorIs(t, err, resolver.ErrWaiting)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups), "the caller left at the timeout of the call")

	<-store.entered

	require.Eventually(t, func() bool { return res.Status().Overdue == 1 }, eventuallyWait, eventuallyTick)
	assert.Equal(t, 1, res.Status().Running)

	ended, cancel := context.WithCancel(context.Background())
	cancel()

	shutdownErr := res.Shutdown(ended)

	require.ErrorIs(t, shutdownErr, resolver.ErrShutdown)
	assert.Equal(
		t,
		"resolver: shutdown ended before the calls in flight: 1 calls still running: context canceled",
		shutdownErr.Error(),
	)

	close(store.gate) // the store answers at last

	require.NoError(t, res.Shutdown(context.Background()))
	assert.Equal(t, 0, res.Status().Overdue)
	assert.Equal(t, 0, res.Status().Running)
}

func TestShutdownIsIdempotent(t *testing.T) {
	t.Parallel()

	full := &lifecycleStore{fakeStore: betaStore()}
	res := newResolver(t, full, &resolver.Options{})

	require.NoError(t, res.Shutdown(context.Background()))
	require.NoError(t, res.Shutdown(context.Background()))
	assert.Equal(t, []string{evShutdown}, full.events, "the store is shut down once")

	plain := newResolver(t, betaStore(), &resolver.Options{})

	require.NoError(t, plain.Shutdown(context.Background()))
	require.NoError(t, plain.Shutdown(context.Background()))
	assert.True(t, plain.Health().Closed)
}

func TestACallerThatIsGoneAnswersFromTheCacheOnly(t *testing.T) {
	t.Parallel()

	store := betaStore()
	res := newResolver(t, store, &resolver.Options{})

	require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	require.Equal(t, [][]string{{callAlice}}, store.callList())

	gone, cancel := context.WithCancel(context.Background())
	cancel()

	for range 20 {
		lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, idZed)}

		err := res.Contains(gone, lookups)

		require.ErrorIs(t, err, resolver.ErrWaiting)
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(
			t,
			[]segment.State{segment.Member, segment.Unknown},
			states(lookups),
			"the cache answers, nothing else",
		)
	}

	assert.Equal(t, [][]string{{callAlice}}, store.callList(), "no call to the store for a caller that is gone")

	allCached := []segment.Lookup{lk(segBeta, idAlice)}

	require.NoError(t, res.Contains(gone, allCached), "a call that the cache answers entirely has nothing to wait for")
	assert.Equal(t, []segment.State{segment.Member}, states(allCached))
}

func TestASegmentThatIsNotLoadedIsNotAskedAgainForAWhile(t *testing.T) {
	t.Parallel()

	store := existsStore{&fakeStore{data: members(map[string][]string{segOther: {idAlice}})}} // beta: not loaded
	rec := &segRecorder{}
	res := newResolver(t, store, &resolver.Options{
		Observer: rec,
		Segments: map[string]resolver.SegmentOptions{segBeta: {BreakerFailures: 1}},
	})

	for range 3 {
		lookups := []segment.Lookup{lk(segBeta, idAlice)}

		require.NoError(t, res.Contains(context.Background(), lookups))
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))

		waitIdle(t, res) // the check of the segment follows the answers
	}

	assert.Equal(
		t,
		[][]string{{callAlice}},
		store.callList(),
		"one call, then the memory of the segment that is not loaded",
	)

	got := res.Status().Segments[segBeta]
	assert.Equal(t, resolver.BreakerClosed, got.Breaker, "the breaker is untouched")
	assert.Zero(t, got.Failures)
	assert.Equal(t, uint64(2), got.NotLoaded)
	assert.Equal(t, uint64(2), rec.Snapshot().NotLoaded)

	res.Invalidate(segBeta)
	store.setData(members(map[string][]string{segBeta: {idAlice}}))

	loaded := []segment.Lookup{lk(segBeta, idAlice)}
	require.NoError(t, res.Contains(context.Background(), loaded))
	assert.Equal(t, []segment.State{segment.Member}, states(loaded), "Invalidate clears the memory")
	assert.Len(t, store.callList(), 2)
}

func TestObservationsPerSegment(t *testing.T) {
	t.Parallel()

	store := &fakeStore{
		data:         members(map[string][]string{segBeta: {idAlice}, segGamma: {}}),
		failSegments: map[string]bool{"delta": true},
	}
	rec := &segRecorder{}
	res := newResolver(t, store, &resolver.Options{Observer: rec, MaxIDBytes: 6})

	require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))

	lookups := []segment.Lookup{
		lk(
			segBeta,
			idAlice,
		),
		lk(segBeta, idZed),
		lk(segGamma, idAlice),
		lk(segBeta, "much-too-long"),
		lk(segBeta, idZed),
	}

	require.NoError(t, res.Contains(context.Background(), lookups))

	calls, segs := rec.observed()

	require.Len(t, calls, 2)
	assert.Equal(t, resolver.CallObservation{
		Lookups:    5,
		Hits:       1,
		Misses:     2,
		Coalesced:  1,
		Oversized:  1,
		StoreCalls: 1,
		Duration:   calls[1].Duration,
	}, calls[1])
	assert.Equal(t, []resolver.SegmentObservation{
		{Segment: segBeta, Lookups: 1, Hits: 0, Misses: 1},
		{Segment: segBeta, Lookups: 4, Hits: 1, Misses: 1, Coalesced: 1, Failure: resolver.ReasonOversized},
		{Segment: segGamma, Lookups: 1, Misses: 1},
	}, segs)
}

func TestObserverSeesTheReasons(t *testing.T) {
	t.Parallel()

	tests := []struct {
		store      storeUnderTest
		opts       *resolver.Options
		prepare    func(*resolver.Resolver)
		name       string
		wantReason resolver.Reason
	}{
		{name: "a failing store", store: &fakeStore{fail: errStore}, wantReason: resolver.ReasonStore},
		{
			name: "a store that returns its own deadline error", store: &fakeStore{fail: context.DeadlineExceeded},
			wantReason: resolver.ReasonTimeout,
		},
		{
			name: "a store that ignores its deadline", store: deafStore(t),
			opts: &resolver.Options{CallTimeout: time.Nanosecond}, wantReason: resolver.ReasonTimeout,
		},
		{
			name: "an open breaker", store: &fakeStore{fail: errStore},
			opts: &resolver.Options{Default: resolver.SegmentOptions{BreakerFailures: 1}},
			prepare: func(res *resolver.Resolver) {
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = res.Contains(context.Background(), []segment.Lookup{lk(segBeta, "warm")})
			},
			wantReason: resolver.ReasonCircuitOpen,
		},
		{
			name: "a segment that is not loaded", store: existsStore{&fakeStore{data: members(map[string][]string{})}},
			prepare: func(res *resolver.Resolver) {
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = res.Contains(context.Background(), []segment.Lookup{lk(segBeta, "warm")})
			},
			wantReason: resolver.ReasonNotLoaded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &segRecorder{}
			opts := &resolver.Options{}

			if tt.opts != nil {
				*opts = *tt.opts
			}

			opts.Observer = rec

			res := newResolver(t, tt.store, opts)

			if tt.prepare != nil {
				tt.prepare(res)
				waitIdle(t, res)
			}

			//nolint:errcheck // test checks state or concurrency; return error not under test
			_ = res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})

			_, segs := rec.observed()
			require.NotEmpty(t, segs)
			assert.Equal(t, tt.wantReason, segs[len(segs)-1].Failure)
		})
	}

	assert.Equal(t, "none", resolver.ReasonNone.String())
	assert.Equal(t, "store", resolver.ReasonStore.String())
	assert.Equal(t, "circuit_open", resolver.ReasonCircuitOpen.String())
	assert.Equal(t, "waiting", resolver.ReasonWaiting.String())
	assert.Equal(t, "timeout", resolver.ReasonTimeout.String())
	assert.Equal(t, "not_loaded", resolver.ReasonNotLoaded.String())
	assert.Equal(t, "oversized", resolver.ReasonOversized.String())
	assert.Equal(t, "invalid", resolver.ReasonInvalid.String())
	assert.Equal(t, "invalid_reason", resolver.Reason(99).String())
}

func TestNoSecretEverAppears(t *testing.T) {
	t.Parallel()

	secrets := []string{"hunter2", "10.9.8.7", secretID(), "semaphore:segment:{vault}", "AKIA-secret"}
	leaky := errLeaky

	var all []string

	collect := func(label string, value any) {
		all = append(all, label+": "+fmt.Sprintf("%v %+v %#v", value, value, value))
	}

	rec := &segRecorder{}
	segs := map[string]resolver.SegmentOptions{
		"vault": {BreakerFailures: 1, Normalize: resolver.NormalizeTrimLower},
	}

	tests := []struct {
		store storeUnderTest
		pre   func(*resolver.Resolver)
		name  string
		ids   []string
	}{
		{name: "the store fails", store: &fakeStore{fail: leaky}, ids: []string{secretID()}},
		{name: "the store panics", store: &fakeStore{panicValue: leaky}, ids: []string{secretID()}},
		{name: "oversized", store: &fakeStore{}, ids: []string{strings.Repeat(secretID(), 3)}},
		{name: "not UTF-8", store: &fakeStore{}, ids: []string{"secret-id-42\xff"}},
		{
			name: "breaker open", store: &fakeStore{fail: leaky}, ids: []string{"secret-id-43"},
			pre: func(res *resolver.Resolver) {
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = res.Contains(context.Background(), []segment.Lookup{lk("vault", secretID())})
			},
		},
		{
			name: "closed", store: &fakeStore{}, ids: []string{secretID()},
			//nolint:errcheck // best-effort cleanup in test teardown
			pre: func(res *resolver.Resolver) { _ = res.Shutdown(context.Background()) },
		},
	}

	for _, tt := range tests {
		res := newResolver(
			t,
			tt.store,
			&resolver.Options{Observer: rec, MaxIDBytes: 20, Segments: segs},
		)

		if tt.pre != nil {
			tt.pre(res)
		}

		lookups := make([]segment.Lookup, len(tt.ids))
		for i, id := range tt.ids {
			lookups[i] = lk("vault", id)
		}

		err := res.Contains(context.Background(), lookups)

		collect(tt.name+" error", err)
		collect(tt.name+" lookups", states(lookups))
		collect(tt.name+" status", res.Status())
		collect(tt.name+" health", res.Health())
	}

	calls, segObs := rec.observed()
	collect("calls", calls)
	collect("segments", segObs)
	collect("stats", rec.Snapshot())

	for _, text := range all {
		for _, secret := range secrets {
			assert.NotContains(t, text, secret)
		}
	}

	var storeErr *resolver.StoreError

	res := newResolver(t, &fakeStore{fail: leaky}, &resolver.Options{})
	err := res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})

	require.ErrorAs(t, err, &storeErr)
	require.ErrorIs(t, err, leaky, "the caller can still reach the error of the store")
	require.ErrorIs(t, storeErr.Err, leaky)
}

// awaitEntered waits for a call to reach the store. A caller that joined another call never gets there: the gate is
// opened so that the test can end, and the test fails.
func awaitEntered(t *testing.T, entered <-chan struct{}, gate chan struct{}) {
	t.Helper()

	select {
	case <-entered:
	case <-time.After(leaveBound):
		close(gate)

		require.FailNow(t, "the caller did not make a call of its own")
	}
}

func (answersThenPanics) Contains(_ context.Context, lookups []segment.Lookup) error {
	lookups[0].State = segment.Member

	panic(errBoom)
}

func TestWhatAStoreSetBeforeItPanickedIsNotTrusted(t *testing.T) {
	t.Parallel()

	res := newResolver(t, answersThenPanics{}, &resolver.Options{})
	lookups := []segment.Lookup{lk(segBeta, idAlice)}

	err := res.Contains(context.Background(), lookups)

	require.ErrorIs(t, err, resolver.ErrProviderPanic)
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	assert.Equal(t, 0, res.Status().Segments[segBeta].Entries, "nothing of it was cached")
}

func TestAnUnansweredLookupWithoutAnExistencerSaysNothingAboutTheSegment(t *testing.T) {
	t.Parallel()

	store := &fakeStore{
		data: members(map[string][]string{segOther: {idAlice}}),
	} // the store cannot tell, and cannot say why
	rec := &segRecorder{}
	res := newResolver(t, store, &resolver.Options{Observer: rec})

	for range 2 {
		lookups := []segment.Lookup{lk(segBeta, idAlice)}

		require.NoError(t, res.Contains(context.Background(), lookups))
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	}

	assert.Equal(
		t,
		[][]string{{callAlice}, {callAlice}},
		store.callList(),
		"asked again: nothing says it is not loaded",
	)
	assert.Equal(t, uint64(0), rec.Snapshot().NotLoaded)

	_, segs := rec.observed()
	assert.Equal(t, resolver.ReasonUnanswered, segs[len(segs)-1].Failure, "an unanswered lookup has a reason")
	assert.Equal(t, "unanswered", resolver.ReasonUnanswered.String())
}

func (leakyLifecycle) Init(context.Context) error { return errLeaky }

func (leakyLifecycle) Exists(context.Context, []string) ([]segment.State, error) {
	return nil, errLeaky
}

func TestInitAndExistsErrorsOfTheStoreDoNotShowTheirText(t *testing.T) {
	t.Parallel()

	res := newResolver(t, leakyLifecycle{betaStore()}, &resolver.Options{})

	initErr := res.Init(context.Background())
	_, existsErr := res.Exists(context.Background(), []string{segBeta})

	for name, err := range map[string]error{nameInit: initErr, nameExists: existsErr} {
		require.Error(t, err, name)
		require.ErrorIs(t, err, errLeaky, name+": the error of the store is still reachable")
		assert.Equal(t, "resolver: the call to the store failed", err.Error(), name)
	}
}

func TestAHugeMaxIDBytesDoesNotOverflow(t *testing.T) {
	t.Parallel()

	store := betaStore()
	res := newResolver(t, store, &resolver.Options{MaxIDBytes: math.MaxInt})
	lookups := []segment.Lookup{lk(segBeta, idAlice)}

	require.NoError(t, res.Contains(context.Background(), lookups))
	assert.Equal(t, []segment.State{segment.Member}, states(lookups))
	assert.Equal(t, [][]string{{callAlice}}, store.callList())
}

func (b blockingShutdown) Shutdown(context.Context) error {
	b.entered <- struct{}{}

	<-b.release

	return nil
}

func TestEveryShutdownCallerIsBoundedByItsOwnContext(t *testing.T) {
	t.Parallel()

	store := blockingShutdown{fakeStore: betaStore(), entered: make(chan struct{}, 1), release: make(chan struct{})}
	res := newResolver(t, store, &resolver.Options{})
	t.Cleanup(func() { close(store.release) })

	first := make(chan error, 1)

	go func() { first <- res.Shutdown(context.Background()) }()

	select {
	case <-store.entered: // the first caller is inside the Shutdown of the store
	case <-time.After(eventuallyWait):
		require.Fail(t, "the Shutdown of the store was not called")
	}

	ended, cancel := context.WithCancel(context.Background())
	cancel()

	second := make(chan error, 1)

	go func() { second <- res.Shutdown(ended) }()

	select {
	case err := <-second:
		require.ErrorIs(t, err, resolver.ErrShutdown)
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(eventuallyWait):
		require.Fail(t, "a second Shutdown was held by the first one past its own context")
	}

	select {
	case err := <-first:
		require.Fail(t, "the first Shutdown returned before the store did", "%v", err)
	default:
	}
}

func (g gatedExists) Exists(ctx context.Context, names []string) ([]segment.State, error) {
	g.entered <- struct{}{}

	<-g.gate

	return g.existsStore.Exists(ctx, names)
}

func TestASlowExistsOfOneSegmentDoesNotHoldBackTheAnswersOfAnother(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	store := gatedExists{
		existsStore: existsStore{&fakeStore{data: members(map[string][]string{segBeta: {idAlice}})}},
		gate:        gate, entered: make(chan struct{}, 1),
	}
	res := newResolver(t, store, &resolver.Options{})

	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})

	// gamma is not held by the store: its lookup stays Unknown, and the check of the segment is slow
	lookups := []segment.Lookup{lk(segGamma, idAlice), lk(segBeta, idAlice)}
	returned := make(chan error, 1)

	go func() { returned <- res.Contains(context.Background(), lookups) }()

	select {
	case err := <-returned:
		require.NoError(t, err)
	case <-time.After(eventuallyWait):
		require.Fail(t, "the answers were held back by the check of the other segment")
	}

	assert.Equal(t, []segment.State{segment.Unknown, segment.Member}, states(lookups))

	// the check starts after the answers are out, and is still waiting on its gate
	select {
	case <-store.entered:
	case <-time.After(eventuallyWait):
		require.Fail(t, "the check of the unanswered segment never started")
	}

	close(gate)
	waitIdle(t, res)

	again := []segment.Lookup{lk(segGamma, idAlice)}
	require.NoError(t, res.Contains(context.Background(), again))
	assert.Equal(t, uint64(1), res.Status().Segments[segGamma].NotLoaded, "the check said the segment is not loaded")
}

func (p panicky) Init(context.Context) error {
	if p.panicIn == evInit {
		panic(secretID())
	}

	return nil
}

func (p panicky) Exists(
	_ context.Context,
	names []string,
) ([]segment.State, error) {
	if p.panicIn == evExists {
		panic(secretID())
	}

	return make([]segment.State, len(names)), nil
}

func (p panicky) Shutdown(context.Context) error {
	if p.panicIn == evShutdown {
		panic(secretID())
	}

	return nil
}

func TestAStoreThatPanicsInAnyMethodIsNotTrustedAndDoesNotCrash(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call            func(*resolver.Resolver) ([]segment.State, error)
		wantErr         error
		name            string
		wantNoSecretErr string
		wantStates      []segment.State
	}{
		{
			name: nameInit,
			call: func(res *resolver.Resolver) ([]segment.State, error) {
				return nil, res.Init(context.Background())
			},
			wantErr: resolver.ErrProviderPanic, wantNoSecretErr: secretID(),
		},
		{
			name: nameExists,
			call: func(res *resolver.Resolver) ([]segment.State, error) {
				return res.Exists(context.Background(), []string{segBeta})
			},
			wantErr: resolver.ErrProviderPanic, wantNoSecretErr: secretID(),
			wantStates: nil, // nothing a store that panicked set is trusted
		},
		{
			name: "Shutdown",
			call: func(res *resolver.Resolver) ([]segment.State, error) {
				return nil, res.Shutdown(context.Background())
			},
			wantErr: resolver.ErrProviderPanic, wantNoSecretErr: secretID(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// not newResolver: its cleanup shuts the resolver down, and a store that panics in Shutdown says so again
			res, newErr := resolver.New(
				panicky{fakeStore: betaStore(), panicIn: strings.ToLower(tt.name)},
				&resolver.Options{},
			)
			require.NoError(t, newErr)

			got, err := tt.call(res)

			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantStates, got)
			assert.NotContains(t, err.Error(), tt.wantNoSecretErr, "the value of the panic is not kept")
		})
	}

	t.Run("the check that follows an unanswered lookup", func(t *testing.T) {
		t.Parallel()

		// beta is not held by the store, so its lookup is unanswered and the resolver asks Exists, which panics
		store := panicky{
			fakeStore: &fakeStore{data: members(map[string][]string{segOther: {idAlice}})},
			panicIn:   evExists,
		}
		res := newResolver(t, store, &resolver.Options{})

		for range 2 {
			lookups := []segment.Lookup{lk(segBeta, idAlice)}

			require.NoError(t, res.Contains(context.Background(), lookups))
			assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))

			waitIdle(t, res)
		}

		assert.Equal(t, [][]string{{callAlice}, {callAlice}}, store.callList(), "nothing was remembered from the panic")
	})
}

func TestARepeatShutdownWithAnEndedContextReturnsTheFinishedResult(t *testing.T) {
	t.Parallel()

	full := &lifecycleStore{fakeStore: betaStore()}
	res := newResolver(t, full, &resolver.Options{})

	require.NoError(t, res.Shutdown(context.Background()))

	ended, cancel := context.WithCancel(context.Background())
	cancel()

	for range 20 { // both cases of the select are ready: the finished one must always win
		require.NoError(t, res.Shutdown(ended))
	}

	assert.Equal(t, []string{evShutdown}, full.events)
}

// Capabilities states the behaviour of the fake.
func (x leakyLifecycle) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: x, Initializer: x}
}

// Capabilities states the behaviour of the fake.
func (b blockingShutdown) Capabilities() segment.Capabilities {
	return segment.Capabilities{Shutdowner: b}
}

// Capabilities states the behaviour of the fake.
func (g gatedExists) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: g}
}

// Capabilities states the behaviour of the fake.
func (p panicky) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: p, Initializer: p, Shutdowner: p}
}

// A caller that leaves is not a failure of the store: the call is counted as unknown with the reason waiting, not as
// failed, and the breaker of the segment does not move. A store that fails is both.
func TestACallerThatLeavesIsNotAStoreFailure(t *testing.T) {
	t.Parallel()

	const requests = 5

	tests := []struct {
		name         string
		wantFailed   uint64
		wantUnknown  uint64
		wantFailures int
		wantState    segment.State
		fail         bool
		leaveWaiting bool
	}{
		{
			name: "cancelled before the call", wantUnknown: requests, wantState: segment.Unknown,
		},
		{
			name:         "cancelled while waiting for the store",
			leaveWaiting: true,
			wantUnknown:  1,
			wantState:    segment.Unknown,
		},
		{
			name:         "the store fails",
			fail:         true,
			wantFailed:   1,
			wantFailures: 1,
			wantUnknown:  1,
			wantState:    segment.Unknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := betaStore()
			counters := &resolver.Counters{}
			res := newResolver(t, store, &resolver.Options{Observer: counters})

			var got []segment.State

			switch {
			case tt.fail:
				store.Fail()

				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				require.Error(t, res.Contains(context.Background(), lookups))

				got = states(lookups)
			case tt.leaveWaiting:
				store.gate = gateFor(t)
				store.entered = make(chan struct{}, 1)
				ctx, cancel := context.WithCancel(context.Background())
				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				done := make(chan struct{})

				go func() {
					defer close(done)

					assert.ErrorIs(t, res.Contains(ctx, lookups), resolver.ErrWaiting)
				}()

				<-store.entered
				cancel()
				waitLeft(t, done, store.gate)

				got = states(lookups)
			default:
				gone, cancel := context.WithCancel(context.Background())
				cancel()

				for range requests {
					lookups := []segment.Lookup{lk(segBeta, idAlice)}
					require.ErrorIs(t, res.Contains(gone, lookups), resolver.ErrWaiting)

					got = states(lookups)
				}
			}

			stats := counters.Snapshot()
			status := res.Status().Segments[segBeta]

			assert.Equal(t, []segment.State{tt.wantState}, got)
			assert.Equal(t, tt.wantFailed, stats.Failed)
			assert.Equal(t, tt.wantUnknown, stats.Unknown)
			assert.Equal(t, tt.wantFailures, status.Failures)
			assert.Equal(t, resolver.BreakerClosed, status.Breaker)
		})
	}
}

func (s *routedStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	name := lookups[0].Segment
	s.entered <- name

	gate := s.slowGate
	if name == segBad {
		gate = s.badGate
	}

	select {
	case <-gate:
	case <-ctx.Done():
		return fmt.Errorf("context: %w", ctx.Err())
	}

	if name == segBad {
		return errStore
	}

	for i := range lookups {
		lookups[i].State = segment.Member
	}

	return nil
}

// ObserveSegment runs the hook when the lookups of a segment stayed unknown because the store failed.
func (h *failureHook) ObserveSegment(seg resolver.SegmentObservation) {
	h.Counters.ObserveSegment(seg)

	if seg.Failure == resolver.ReasonStore && h.onFailed != nil {
		h.onFailed()
	}
}

// A caller that leaves while the store failed another lookup of its call is a failed call: the failure of the store is
// not hidden by the departure, whether the failed lookup is the one that the caller waited for first or one that was
// already answered when it left.
func TestACallerThatLeavesAfterAStoreFailureIsAFailedCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		order      []string
		wantFailed uint64
	}{
		{name: "the failed lookup is awaited first", order: []string{segBad, segSlow}, wantFailed: 2},
		{
			name:       "the failed lookup is answered while the caller waits for the other",
			order:      []string{segSlow, segBad},
			wantFailed: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &routedStore{
				slowGate: make(chan struct{}), badGate: make(chan struct{}), entered: make(chan string, 8),
			}
			hook := &failureHook{Counters: &resolver.Counters{}}
			res := newResolver(t, store, &resolver.Options{Observer: hook})

			var wg sync.WaitGroup

			t.Cleanup(wg.Wait)
			t.Cleanup(func() {
				close(store.slowGate)

				select {
				case <-store.badGate:
				default:
					close(store.badGate)
				}
			})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			hook.onFailed = cancel

			// one caller holds the flight of segSlow, another the flight of segBad
			//nolint:errcheck // test checks state or concurrency; return error not under test
			wg.Go(func() { _ = res.Contains(context.Background(), []segment.Lookup{lk(segSlow, idAlice)}) })
			require.Equal(t, segSlow, <-store.entered)

			// the caller of segBad accounts its own failed call after the observer ran the hook, so it is awaited
			badCaller := make(chan struct{})

			wg.Go(func() {
				defer close(badCaller)

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = res.Contains(context.Background(), []segment.Lookup{lk(segBad, idAlice)})
			})
			require.Equal(t, segBad, <-store.entered)

			// the caller of the test joins both flights; the failure of the second ends its context
			lookups := make([]segment.Lookup, len(tt.order))
			for i, name := range tt.order {
				lookups[i] = lk(name, idAlice)
			}

			done := make(chan error, 1)

			go func() { done <- res.Contains(ctx, lookups) }()

			waitForJoin(t, res, segSlow)
			waitForJoin(t, res, segBad)
			close(store.badGate)

			select {
			case err := <-done:
				require.ErrorIs(t, err, resolver.ErrWaiting)
			case <-time.After(leaveBound):
				require.FailNow(t, "the caller was held past the end of its context")
			}

			<-badCaller

			assert.Equal(t, tt.wantFailed, hook.Snapshot().Failed)
		})
	}
}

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

func (o *panicBreakerObserver) ObserveBreaker(ev resolver.BreakerEvent) {
	o.Observer.ObserveBreaker(ev)

	if ev.Segment == o.panicOnSegment && ev.To == o.panicOnState {
		panic("observer panicked on breaker transition")
	}
}

// A panic during settle (for example, from ObserveBreaker on the first segment in a batch) still releases
// half-open breaker probes on the remaining segments so they do not stay stuck returning ErrCircuitOpen.
func TestResolver_Contains_PanicInSettleReleasesOtherHalfOpenProbes(t *testing.T) {
	t.Parallel()

	const segAlpha = "alpha"

	tests := []struct {
		wantBatchErr    error
		wantFollowErr   error
		name            string
		panicOnSeg      string
		wantBatchStates []segment.State
		wantFollowState []segment.State
		wantBetaBreaker resolver.BreakerState
	}{
		{
			name:            "observer panic on alpha releases beta half-open probe",
			panicOnSeg:      segAlpha,
			wantBatchErr:    resolver.ErrProviderPanic,
			wantBatchStates: []segment.State{segment.Unknown, segment.Unknown},
			wantFollowState: []segment.State{segment.Member},
			wantBetaBreaker: resolver.BreakerClosed,
		},
		{
			name:            "healthy batch closes both half-open probes",
			wantBatchStates: []segment.State{segment.Member, segment.Member},
			wantFollowState: []segment.State{segment.Member},
			wantBetaBreaker: resolver.BreakerClosed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newStepClock()
			store := &fakeStore{
				data: members(map[string][]string{
					segAlpha: {idAlice},
					segBeta:  {idAlice},
				}),
			}
			store.Fail()

			obs := &panicBreakerObserver{
				Observer:       &resolver.Counters{},
				panicOnSegment: tt.panicOnSeg,
				panicOnState:   resolver.BreakerClosed,
			}

			res := newResolver(t, store, &resolver.Options{
				Now:      clk.Now,
				Observer: obs,
				Default: resolver.SegmentOptions{
					BreakerFailures: 1,
					BreakerCooldown: time.Minute,
					NoCache:         true,
				},
			})

			openLookups := []segment.Lookup{lk(segAlpha, idAlice), lk(segBeta, idAlice)}
			require.ErrorIs(t, res.Contains(t.Context(), openLookups), errStore)

			clk.Advance(time.Minute)
			store.Heal()

			batchLookups := []segment.Lookup{lk(segAlpha, idAlice), lk(segBeta, idAlice)}
			batchErr := res.Contains(t.Context(), batchLookups)
			require.ErrorIs(t, batchErr, tt.wantBatchErr)
			assert.Equal(t, tt.wantBatchStates, states(batchLookups))

			followLookups := []segment.Lookup{lk(segBeta, idAlice)}
			followErr := res.Contains(t.Context(), followLookups)
			require.ErrorIs(t, followErr, tt.wantFollowErr)
			assert.Equal(t, tt.wantFollowState, states(followLookups))
			assert.Equal(t, tt.wantBetaBreaker, res.Status().Segments[segBeta].Breaker)
		})
	}
}

func secretID() string {
	return testsecret.Decode("c2VjcmV0LWlkLTQy")
}
