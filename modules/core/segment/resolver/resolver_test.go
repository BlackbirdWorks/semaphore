package resolver_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	callAlice      = "beta:alice"
	callZed        = "beta:zed"
	callGammaAlice = "gamma:alice"
	eventuallyWait = 10 * time.Second
	eventuallyTick = time.Millisecond
	leaveBound     = 5 * time.Second
	segBeta        = "beta"
	idAlice        = "alice"
	idZed          = "zed"
)

const spaced = " A "

var _ segment.Provider = (*resolver.Resolver)(nil)

type lifecycleStore struct {
	*fakeStore

	events []string
}

// atomicStore is a store that reports its atomic existence check.
type atomicStore struct{ atomic bool }

// plainStore is a store that does not implement the interface.
type plainStore struct{ segment.NoCapabilities }

func lk(seg, id string) segment.Lookup { return segment.Lookup{Segment: seg, ID: id} }

func states(lookups []segment.Lookup) []segment.State {
	out := make([]segment.State, len(lookups))
	for i := range lookups {
		out[i] = lookups[i].State
	}

	return out
}

func newResolver(t *testing.T, store segment.Provider, opts *resolver.Options) *resolver.Resolver {
	t.Helper()

	res, err := resolver.New(store, opts)
	require.NoError(t, err)

	// every resolver of a test is shut down when the test ends, so that no run loop is mid-exit when the leak scan of
	// TestMain looks: a store that waits on a gate is released first, the wait is bounded
	t.Cleanup(func() {
		if releaser, ok := store.(interface{ Release() }); ok {
			releaser.Release()
		}

		ctx, cancel := context.WithTimeout(context.Background(), eventuallyWait)
		defer cancel()

		assert.NoError(
			t,
			res.Shutdown(ctx),
		)
	})

	return res
}

func betaStore() *fakeStore {
	return &fakeStore{data: members(map[string][]string{segBeta: {idAlice}})}
}

func TestContainsCaching(t *testing.T) {
	t.Parallel()

	type step struct {
		wantErr    error
		lookups    []segment.Lookup
		wantStates []segment.State
	}

	tests := []struct {
		store     storeUnderTest
		opts      *resolver.Options
		name      string
		steps     []step
		wantCalls [][]string
	}{
		{
			name: "a member and a non member are served from the cache the second time",
			steps: []step{
				{
					lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, idZed)},
					wantStates: []segment.State{segment.Member, segment.NotMember},
				},
				{
					lookups:    []segment.Lookup{lk(segBeta, idZed), lk(segBeta, idAlice)},
					wantStates: []segment.State{segment.NotMember, segment.Member},
				},
			},
			wantCalls: [][]string{{callAlice, callZed}},
		},
		{
			name:  "an unknown answer is never cached: the store is asked again, it did not say the segment is not loaded",
			store: &fakeStore{data: members(map[string][]string{segOther: {idAlice}})},
			steps: []step{
				{lookups: []segment.Lookup{lk(segBeta, idAlice)}, wantStates: []segment.State{segment.Unknown}},
				{lookups: []segment.Lookup{lk(segBeta, idAlice)}, wantStates: []segment.State{segment.Unknown}},
			},
			wantCalls: [][]string{{callAlice}, {callAlice}},
		},
		{
			name:  "an error is never cached",
			store: &fakeStore{data: members(map[string][]string{segBeta: {idAlice}}), fail: errStore},
			steps: []step{
				{
					lookups:    []segment.Lookup{lk(segBeta, idAlice)},
					wantStates: []segment.State{segment.Unknown},
					wantErr:    errStore,
				},
				{
					lookups:    []segment.Lookup{lk(segBeta, idAlice)},
					wantStates: []segment.State{segment.Unknown},
					wantErr:    errStore,
				},
			},
			wantCalls: [][]string{{callAlice}, {callAlice}},
		},
		{
			name: "only the misses go to the store and positions are kept",
			steps: []step{
				{lookups: []segment.Lookup{lk(segBeta, idAlice)}, wantStates: []segment.State{segment.Member}},
				{
					lookups:    []segment.Lookup{lk(segBeta, idZed), lk(segBeta, idAlice), lk(segBeta, "bob")},
					wantStates: []segment.State{segment.NotMember, segment.Member, segment.NotMember},
				},
			},
			wantCalls: [][]string{{callAlice}, {callZed, "beta:bob"}},
		},
		{
			name: "the same lookup twice in a call is asked once",
			steps: []step{
				{
					lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, idAlice)},
					wantStates: []segment.State{segment.Member, segment.Member},
				},
			},
			wantCalls: [][]string{{callAlice}},
		},
		{
			name: "NoCache asks the store every time",
			opts: &resolver.Options{Default: resolver.SegmentOptions{NoCache: true}},
			steps: []step{
				{lookups: []segment.Lookup{lk(segBeta, idAlice)}, wantStates: []segment.State{segment.Member}},
				{lookups: []segment.Lookup{lk(segBeta, idAlice)}, wantStates: []segment.State{segment.Member}},
			},
			wantCalls: [][]string{{callAlice}, {callAlice}},
		},
		{
			name: "trimLower normalises before the cache and the store",
			opts: &resolver.Options{
				Segments: map[string]resolver.SegmentOptions{segBeta: {Normalize: resolver.NormalizeTrimLower}},
			},
			steps: []step{
				{lookups: []segment.Lookup{lk(segBeta, "  Alice ")}, wantStates: []segment.State{segment.Member}},
				{lookups: []segment.Lookup{lk(segBeta, "ALICE")}, wantStates: []segment.State{segment.Member}},
			},
			wantCalls: [][]string{{callAlice}},
		},
		{
			name: "an id that trims to nothing is not asked and is not a member",
			opts: &resolver.Options{
				Segments: map[string]resolver.SegmentOptions{segBeta: {Normalize: resolver.NormalizeTrimLower}},
			},
			steps: []step{
				{lookups: []segment.Lookup{lk(segBeta, "  \t")}, wantStates: []segment.State{segment.NotMember}},
			},
			wantCalls: [][]string{},
		},
		{
			// An empty id (a non-bucketing flag evaluated with an empty targeting key) is the same under every
			// normalisation: the store is asked, and the adapters answer not a member without a request.
			name: "an empty id goes to the store, normalised or not",
			opts: &resolver.Options{
				Segments: map[string]resolver.SegmentOptions{segBeta: {Normalize: resolver.NormalizeTrimLower}},
			},
			steps: []step{
				{lookups: []segment.Lookup{lk(segBeta, "")}, wantStates: []segment.State{segment.NotMember}},
			},
			wantCalls: [][]string{{"beta:"}},
		},
		{
			name: "an empty id goes to the store with no normalisation",
			steps: []step{
				{lookups: []segment.Lookup{lk(segBeta, "")}, wantStates: []segment.State{segment.NotMember}},
			},
			wantCalls: [][]string{{"beta:"}},
		},
		{
			name:  "the answers of a segment are kept apart from another segment",
			store: &fakeStore{data: members(map[string][]string{segBeta: {idAlice}, segGamma: {}})},
			steps: []step{
				{
					lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segGamma, idAlice)},
					wantStates: []segment.State{segment.Member, segment.NotMember},
				},
				{
					lookups:    []segment.Lookup{lk(segGamma, idAlice), lk(segBeta, idAlice)},
					wantStates: []segment.State{segment.NotMember, segment.Member},
				},
			},
			wantCalls: [][]string{{callAlice, callGammaAlice}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := tt.store
			if store == nil {
				store = betaStore()
			}

			res := newResolver(t, store, tt.opts)

			for _, step := range tt.steps {
				err := res.Contains(context.Background(), step.lookups)

				if step.wantErr != nil {
					require.ErrorIs(t, err, step.wantErr)
				} else {
					require.NoError(t, err)
				}

				assert.Equal(t, step.wantStates, states(step.lookups))
			}

			assert.Equal(t, tt.wantCalls, store.callList())
		})
	}
}

func TestContainsNoLookups(t *testing.T) {
	t.Parallel()

	store := betaStore()
	res := newResolver(t, store, &resolver.Options{})

	require.NoError(t, res.Contains(context.Background(), nil))
	assert.Empty(t, store.callList())
}

func TestBreakerThroughTheResolver(t *testing.T) {
	t.Parallel()

	type step struct {
		wantErr    error
		lookups    []segment.Lookup
		wantStates []segment.State
	}

	alice := func() []segment.Lookup { return []segment.Lookup{lk(segBeta, idAlice)} }
	unknown := []segment.State{segment.Unknown}

	tests := []struct {
		store        storeUnderTest
		opts         *resolver.Options
		wantBreakers map[string]resolver.BreakerState
		name         string
		steps        []step
		wantCalls    [][]string
		wantStats    resolver.Stats
	}{
		{
			name:  "it opens after the configured failures and then calls nothing",
			store: &fakeStore{data: members(map[string][]string{segBeta: {idAlice}}), fail: errStore},
			opts: &resolver.Options{
				Segments: map[string]resolver.SegmentOptions{segBeta: {BreakerFailures: 2, NoCache: true}},
			},
			steps: []step{
				{lookups: alice(), wantStates: unknown, wantErr: errStore},
				{lookups: alice(), wantStates: unknown, wantErr: errStore},
				{lookups: alice(), wantStates: unknown, wantErr: resolver.ErrCircuitOpen},
			},
			wantCalls:    [][]string{{callAlice}, {callAlice}},
			wantBreakers: map[string]resolver.BreakerState{segBeta: resolver.BreakerOpen},
			wantStats: resolver.Stats{
				Calls:          3,
				Lookups:        3,
				Misses:         2,
				ShortCircuited: 1,
				Unknown:        3,
				Failed:         3,
				StoreCalls:     2,
				StoreFailed:    2,
				BreakerOpened:  1,
			},
		},
		{
			name: "it is per segment: the other segment keeps its answers",
			store: &fakeStore{
				data:         members(map[string][]string{segBeta: {idAlice}, segGamma: {idAlice}}),
				failSegments: map[string]bool{segBeta: true},
			},
			opts: &resolver.Options{Default: resolver.SegmentOptions{BreakerFailures: 1, NoCache: true}},
			steps: []step{
				{
					lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segGamma, idAlice)},
					wantStates: []segment.State{segment.Unknown, segment.Member},
					wantErr:    errStore,
				},
				{
					lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segGamma, idAlice)},
					wantStates: []segment.State{segment.Unknown, segment.Member},
					wantErr:    resolver.ErrCircuitOpen,
				},
			},
			wantCalls: [][]string{{callAlice, callGammaAlice}, {callGammaAlice}},
			wantBreakers: map[string]resolver.BreakerState{
				segBeta:  resolver.BreakerOpen,
				segGamma: resolver.BreakerClosed,
			},
			wantStats: resolver.Stats{
				Calls:          2,
				Lookups:        4,
				Misses:         3,
				ShortCircuited: 1,
				Unknown:        2,
				Failed:         2,
				StoreCalls:     2,
				StoreFailed:    1,
				BreakerOpened:  1,
			},
		},
		{
			name:  "NoBreaker never opens",
			store: &fakeStore{fail: errStore},
			opts: &resolver.Options{
				Default: resolver.SegmentOptions{NoBreaker: true, NoCache: true, BreakerFailures: 1},
			},
			steps: []step{
				{lookups: alice(), wantStates: unknown, wantErr: errStore},
				{lookups: alice(), wantStates: unknown, wantErr: errStore},
				{lookups: alice(), wantStates: unknown, wantErr: errStore},
			},
			wantCalls:    [][]string{{callAlice}, {callAlice}, {callAlice}},
			wantBreakers: map[string]resolver.BreakerState{segBeta: resolver.BreakerClosed},
			wantStats: resolver.Stats{
				Calls:       3,
				Lookups:     3,
				Misses:      3,
				Unknown:     3,
				Failed:      3,
				StoreCalls:  3,
				StoreFailed: 3,
			},
		},
		{
			name:  "an unanswered lookup is neither a failure nor a success, and says nothing about the segment",
			store: &fakeStore{data: members(map[string][]string{segOther: {idAlice}})},
			opts:  &resolver.Options{Default: resolver.SegmentOptions{BreakerFailures: 1, NoCache: true}},
			steps: []step{
				{lookups: alice(), wantStates: unknown},
				{lookups: alice(), wantStates: unknown},
			},
			wantCalls:    [][]string{{callAlice}, {callAlice}},
			wantBreakers: map[string]resolver.BreakerState{segBeta: resolver.BreakerClosed},
			wantStats:    resolver.Stats{Calls: 2, Lookups: 2, Misses: 2, Unknown: 2, StoreCalls: 2},
		},
		{
			name:  "a segment that the store says is not loaded is neither a failure nor a success, and is not asked again",
			store: existsStore{&fakeStore{data: members(map[string][]string{segOther: {idAlice}})}},
			opts:  &resolver.Options{Default: resolver.SegmentOptions{BreakerFailures: 1, NoCache: true}},
			steps: []step{
				{lookups: alice(), wantStates: unknown},
				{lookups: alice(), wantStates: unknown},
			},
			wantCalls:    [][]string{{callAlice}},
			wantBreakers: map[string]resolver.BreakerState{segBeta: resolver.BreakerClosed},
			wantStats:    resolver.Stats{Calls: 2, Lookups: 2, Misses: 1, NotLoaded: 1, Unknown: 2, StoreCalls: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counters := &resolver.Counters{}
			tt.opts.Observer = counters
			res := newResolver(t, tt.store, tt.opts)

			for _, stp := range tt.steps {
				err := res.Contains(context.Background(), stp.lookups)

				if stp.wantErr != nil {
					require.ErrorIs(t, err, stp.wantErr)
				} else {
					require.NoError(t, err)
				}

				assert.Equal(t, stp.wantStates, states(stp.lookups))
				waitIdle(t, res)
			}

			assert.Equal(t, tt.wantCalls, tt.store.callList())

			got := map[string]resolver.BreakerState{}
			for name, seg := range res.Status().Segments {
				got[name] = seg.Breaker
			}

			assert.Equal(t, tt.wantBreakers, got)

			stats := counters.Snapshot()
			stats.Duration = 0
			assert.Equal(t, tt.wantStats, stats)
		})
	}
}

// waitLeft waits for a caller to return while the gate of the store is shut. A caller that is still there after the
// bound is held past its context: the gate is opened so that the test can end, and the test fails.
func waitLeft(t *testing.T, left <-chan struct{}, gate chan struct{}) {
	t.Helper()

	select {
	case <-left:
	case <-time.After(leaveBound):
		close(gate)
		<-left

		require.FailNow(t, "the caller was held past the end of its context")
	}
}

func waitForJoin(t *testing.T, res *resolver.Resolver, name string) {
	t.Helper()

	assert.Eventually(
		t,
		func() bool { return res.Status().Segments[name].Joined >= 1 },
		eventuallyWait,
		eventuallyTick,
	)
}

func TestCoalescingAndWaitingCallers(t *testing.T) {
	t.Parallel()

	store := betaStore()
	store.gate = gateFor(t)
	store.entered = make(chan struct{}, 4)
	counters := &resolver.Counters{}
	res := newResolver(t, store, &resolver.Options{Observer: counters})

	var wg sync.WaitGroup

	leadLookups := []segment.Lookup{lk(segBeta, idAlice)}

	var leadErr error

	wg.Go(func() { leadErr = res.Contains(context.Background(), leadLookups) })

	<-store.entered // the shared call is in the store

	followCtx, cancelFollower := context.WithCancel(context.Background())
	followLookups := []segment.Lookup{lk(segBeta, idAlice)}
	followDone := make(chan struct{})

	var followErr error

	go func() {
		defer close(followDone)

		followErr = res.Contains(followCtx, followLookups)
	}()

	waitForJoin(t, res, segBeta)
	cancelFollower()
	waitLeft(t, followDone, store.gate) // the follower leaves while the store has not answered: the gate is still shut

	close(store.gate)
	wg.Wait()

	require.ErrorIs(t, followErr, resolver.ErrWaiting)
	require.ErrorIs(t, followErr, context.Canceled)
	assert.Equal(t, []segment.State{segment.Unknown}, states(followLookups))

	require.NoError(t, leadErr)
	assert.Equal(t, []segment.State{segment.Member}, states(leadLookups))
	assert.Equal(t, [][]string{{callAlice}}, store.callList(), "one call for both callers")
	assert.Equal(t, []error{nil}, store.ctxErrors(), "the context of the call outlived the follower")
	assert.Equal(t, uint64(1), counters.Snapshot().Coalesced)
}

func TestLeaderLeavesButFollowerGetsTheAnswer(t *testing.T) {
	t.Parallel()

	store := betaStore()
	store.gate = gateFor(t)
	store.entered = make(chan struct{}, 4)
	res := newResolver(t, store, &resolver.Options{})

	var wg sync.WaitGroup

	leadCtx, cancelLeader := context.WithCancel(context.Background())
	leadLookups := []segment.Lookup{lk(segBeta, idAlice)}
	followLookups := []segment.Lookup{lk(segBeta, idAlice)}
	leadDone := make(chan struct{})

	var leadErr, followErr error

	go func() {
		defer close(leadDone)

		leadErr = res.Contains(leadCtx, leadLookups)
	}()

	<-store.entered

	wg.Go(func() { followErr = res.Contains(context.Background(), followLookups) })

	waitForJoin(t, res, segBeta)
	cancelLeader()
	waitLeft(t, leadDone, store.gate)
	close(store.gate)
	wg.Wait()

	require.ErrorIs(t, leadErr, resolver.ErrWaiting)
	assert.Equal(t, []segment.State{segment.Unknown}, states(leadLookups))
	require.NoError(t, followErr)
	assert.Equal(t, []segment.State{segment.Member}, states(followLookups))
	assert.Equal(t, [][]string{{callAlice}}, store.callList())
	assert.Equal(t, []error{nil}, store.ctxErrors(), "the shared call outlived the caller that started it")
}

func TestDifferentLookupsAreNotCoalesced(t *testing.T) {
	t.Parallel()

	store := betaStore()
	res := newResolver(t, store, &resolver.Options{Default: resolver.SegmentOptions{NoCache: true}})

	first := []segment.Lookup{lk(segBeta, idAlice)}
	second := []segment.Lookup{lk(segBeta, idZed)}

	require.NoError(t, res.Contains(context.Background(), first))
	require.NoError(t, res.Contains(context.Background(), second))
	assert.Equal(t, [][]string{{callAlice}, {callZed}}, store.callList())
}

func TestPanickingStoreIsAnError(t *testing.T) {
	t.Parallel()

	store := &fakeStore{panicValue: errBoom}
	res := newResolver(t, store, &resolver.Options{})
	lookups := []segment.Lookup{lk(segBeta, idAlice)}

	err := res.Contains(context.Background(), lookups)

	require.ErrorIs(t, err, resolver.ErrProviderPanic)
	assert.NotContains(t, err.Error(), "boom")
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
}

func TestInvalidateDropsTheCachedAnswers(t *testing.T) {
	t.Parallel()

	store := betaStore()
	res := newResolver(t, store, &resolver.Options{})

	require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	assert.Equal(t, 1, res.Status().Segments[segBeta].Entries)

	res.Invalidate(segOther)
	res.Invalidate(segBeta)
	assert.Equal(t, 0, res.Status().Segments[segBeta].Entries)

	require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	assert.Equal(t, [][]string{{callAlice}, {callAlice}}, store.callList())
}

func TestLifecycle(t *testing.T) {
	t.Parallel()

	plain := newResolver(t, betaStore(), &resolver.Options{})
	require.NoError(t, plain.Init(context.Background()))

	_, err := plain.Exists(context.Background(), []string{segBeta})
	require.ErrorIs(t, err, resolver.ErrUnsupported)

	full := &lifecycleStore{fakeStore: betaStore()}
	res := newResolver(t, full, &resolver.Options{})

	require.NoError(t, res.Init(context.Background()))

	got, err := res.Exists(context.Background(), []string{segBeta, "x"})
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, got)

	require.NoError(t, res.Shutdown(context.Background()))
	assert.True(t, res.Status().Closed)
	assert.Equal(t, []string{evInit, evExists, evShutdown}, full.events)

	err = res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
	require.ErrorIs(t, err, resolver.ErrClosed)
}

func TestShutdownWaitsForTheCallsInFlightUntilItsContextEnds(t *testing.T) {
	t.Parallel()

	store := betaStore()
	store.gate = gateFor(t)
	store.entered = make(chan struct{}, 1)
	store.deaf = true // only opening the gate lets the call return, whatever the speed of the test
	res := newResolver(t, store, &resolver.Options{})

	var wg sync.WaitGroup

	//nolint:errcheck // test checks state or concurrency; return error not under test
	wg.Go(func() { _ = res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}) })

	<-store.entered

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := res.Shutdown(ctx)

	require.ErrorIs(t, err, resolver.ErrShutdown)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(
		t,
		"resolver: shutdown ended before the calls in flight: 1 calls still running: context canceled",
		err.Error(),
	)

	close(store.gate)
	wg.Wait()
	require.NoError(t, res.Shutdown(context.Background()))
}

func (l *lifecycleStore) Init(context.Context) error {
	l.events = append(l.events, evInit)

	return nil
}

func (l *lifecycleStore) Shutdown(context.Context) error {
	l.events = append(l.events, evShutdown)

	return nil
}

func (l *lifecycleStore) Exists(
	_ context.Context,
	names []string,
) ([]segment.State, error) {
	l.events = append(l.events, evExists)

	out := make([]segment.State, len(names))
	for i, name := range names {
		out[i] = segment.NotMember
		if _, ok := l.data[name]; ok {
			out[i] = segment.Member
		}
	}

	return out, nil
}

// Capabilities states the behaviour of the fake.
func (l *lifecycleStore) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: l, Initializer: l, Shutdowner: l}
}

func (atomicStore) Contains(context.Context, []segment.Lookup) error { return nil }

func (s atomicStore) AtomicExistence() bool { return s.atomic }

func (plainStore) Contains(context.Context, []segment.Lookup) error { return nil }

func TestResolverAtomicExistence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		inner segment.Provider
		name  string
		want  bool
	}{
		{name: "a store that does it", inner: atomicStore{atomic: true}, want: true},
		{name: "a store that reports false", inner: atomicStore{}},
		{name: "a store that has no such interface falls back to the non-atomic behaviour", inner: plainStore{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			res, err := resolver.New(tt.inner, nil)
			require.NoError(t, err)

			assert.Equal(t, tt.want, res.AtomicExistence())
			assert.Equal(t, tt.want, segment.HasAtomicExistence(res))
		})
	}
}

// Capabilities states the behaviour of the fake.
func (s atomicStore) Capabilities() segment.Capabilities {
	return segment.Capabilities{Atomic: s}
}

// The resolver states that it starts, stops, reports on and checks the existence of its store, whatever the store
// has: what it does with a store that has not is the behaviour of the resolver itself.
func TestResolver_Capabilities(t *testing.T) {
	t.Parallel()

	tests := []struct {
		store      func() segment.Provider
		name       string
		wantHealth segment.Health
		wantAtomic bool
		wantInit   bool
	}{
		{
			name:       "a plain store",
			store:      func() segment.Provider { return plainStore{} },
			wantHealth: segment.Health{Ready: true},
		},
		{
			name:       "a store with a lifecycle",
			store:      func() segment.Provider { return &lifecycleStore{fakeStore: betaStore()} },
			wantHealth: segment.Health{Ready: true},
			wantInit:   true,
		},
		{
			name:       "a store that does an atomic check",
			store:      func() segment.Provider { return atomicStore{atomic: true} },
			wantHealth: segment.Health{Ready: true},
			wantAtomic: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			res := newResolver(t, tt.store(), nil)
			caps := res.Capabilities()

			require.NotNil(t, caps.Initializer)
			require.NotNil(t, caps.Shutdowner)
			require.NotNil(t, caps.Existencer)
			require.NotNil(t, caps.Health)
			require.NotNil(t, caps.Atomic)
			assert.Nil(t, caps.Stale)
			assert.False(t, caps.AnswersFromMemory)
			assert.Equal(t, tt.wantHealth, caps.Health.Health())
			assert.Equal(t, tt.wantAtomic, caps.Atomic.AtomicExistence())

			_, err := caps.Existencer.Exists(context.Background(), []string{"s"})
			assert.Equal(t, !tt.wantInit, err != nil, "only a store that has an existence check answers")
			require.NoError(t, caps.Initializer.Init(context.Background()))
		})
	}
}

// TestResolverConforms runs the conformance suite on each decorator of the resolver, stacked on a fake store.
func TestResolverConforms(t *testing.T) {
	t.Parallel()

	stacks := []struct {
		opts *resolver.Options
		name string
	}{
		{name: "defaults", opts: &resolver.Options{}},
		{name: "cache only", opts: &resolver.Options{Default: resolver.SegmentOptions{NoBreaker: true}}},
		{name: "breaker only", opts: &resolver.Options{Default: resolver.SegmentOptions{NoCache: true}}},
		{
			name: "coalescing only",
			opts: &resolver.Options{Default: resolver.SegmentOptions{NoCache: true, NoBreaker: true}},
		},
		{
			name: "explicit normalization none",
			opts: &resolver.Options{Default: resolver.SegmentOptions{Normalize: resolver.NormalizeNone}},
		},
	}

	for _, stack := range stacks {
		t.Run(stack.name, func(t *testing.T) {
			t.Parallel()

			segmenttest.Run(t, func(data segmenttest.Data) (segmenttest.Fixture, error) {
				store := &fakeStore{data: members(data)}

				res, err := resolver.New(store, stack.opts)
				if err != nil {
					return segmenttest.Fixture{}, fmt.Errorf("new: %w", err)
				}

				return segmenttest.Fixture{
					Provider: res,
					Missing:  segment.MissingUnknown,
					Backend:  store,
					Close: func() {
						store.Release()

						//nolint:errcheck // best-effort cleanup in test teardown
						_ = res.Shutdown(context.Background())
					},
				}, nil
			}, nil)
		})
	}
}

func TestNormalizeID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		norm   resolver.Normalization
		id     string
		want   string
		wantOK bool
	}{
		{name: "none keeps the id", norm: resolver.NormalizeNone, id: spaced, want: spaced, wantOK: true},
		{name: "empty means none", id: spaced, want: spaced, wantOK: true},
		{name: "none keeps invalid UTF-8", norm: resolver.NormalizeNone, id: "\xff", want: "\xff", wantOK: true},
		{name: "trimLower", norm: resolver.NormalizeTrimLower, id: "  Ünï@X.COM\t", want: "ünï@x.com", wantOK: true},
		{name: "trimLower refuses invalid UTF-8", norm: resolver.NormalizeTrimLower, id: "a\xff"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := resolver.NormalizeID(tt.norm, tt.id)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantOK, ok)
		})
	}
}

func TestNewValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		store   segment.Provider
		wantErr error
		opts    *resolver.Options
		name    string
	}{
		{
			name:  "valid",
			store: &fakeStore{},
			opts:  &resolver.Options{Segments: map[string]resolver.SegmentOptions{segBeta: {TTL: time.Second}}},
		},
		{name: "nil provider", wantErr: resolver.ErrNilProvider},
		{
			name:    "negative call timeout",
			store:   &fakeStore{},
			opts:    &resolver.Options{CallTimeout: -1},
			wantErr: resolver.ErrInvalidOptions,
		},
		{
			name:    "bad segment name",
			store:   &fakeStore{},
			opts:    &resolver.Options{Segments: map[string]resolver.SegmentOptions{"Bad Name": {}}},
			wantErr: resolver.ErrInvalidOptions,
		},
		{
			name:    "bad normalization",
			store:   &fakeStore{},
			opts:    &resolver.Options{Default: resolver.SegmentOptions{Normalize: "x"}},
			wantErr: resolver.ErrInvalidOptions,
		},
		{
			name:    "negative ttl",
			store:   &fakeStore{},
			opts:    &resolver.Options{Default: resolver.SegmentOptions{TTL: -1}},
			wantErr: resolver.ErrInvalidOptions,
		},
		{
			name:    "negative entries",
			store:   &fakeStore{},
			opts:    &resolver.Options{Default: resolver.SegmentOptions{MaxEntries: -1}},
			wantErr: resolver.ErrInvalidOptions,
		},
		{
			name:    "negative breaker failures",
			store:   &fakeStore{},
			opts:    &resolver.Options{Default: resolver.SegmentOptions{BreakerFailures: -1}},
			wantErr: resolver.ErrInvalidOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			res, err := resolver.New(tt.store, tt.opts)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, res)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, res)
		})
	}
}

func TestCountersAndObserver(t *testing.T) {
	t.Parallel()

	counters := &resolver.Counters{}
	res := newResolver(t, betaStore(), &resolver.Options{Observer: counters})

	require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, idZed)}))
	require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice), lk("other", "x")}))

	stats := counters.Snapshot()

	assert.Equal(t, resolver.Stats{
		Calls: 2, Lookups: 4, Hits: 1, Misses: 3, Unknown: 1, StoreCalls: 2,
		Duration: stats.Duration,
	}, stats)
	assert.GreaterOrEqual(t, stats.Duration, time.Duration(0))

	dist := counters.Distribution()

	var inBuckets, inReasons uint64
	for _, n := range dist.DurationBuckets {
		inBuckets += n
	}

	for _, n := range dist.Reasons {
		inReasons += n
	}

	assert.Equal(t, uint64(2), inBuckets, "each call is in one bucket")
	assert.Equal(t, stats.Unknown, inReasons, "each unknown lookup has a reason")
}

func TestCountersDistribution(t *testing.T) {
	t.Parallel()

	counters := &resolver.Counters{}
	counters.ObserveCall(resolver.CallObservation{Duration: 3 * time.Millisecond})
	counters.ObserveCall(resolver.CallObservation{Duration: time.Hour})
	counters.ObserveCall(resolver.CallObservation{Duration: -1})
	counters.ObserveSegment(resolver.SegmentObservation{Unknown: 2, Failure: resolver.ReasonCircuitOpen})
	counters.ObserveSegment(resolver.SegmentObservation{Unknown: 1, Failure: resolver.Reason(200)})
	counters.ObserveSegment(resolver.SegmentObservation{Unknown: 0, Failure: resolver.ReasonStore})
	counters.ObserveSegment(resolver.SegmentObservation{Unknown: -3, Failure: resolver.ReasonStore})

	want := resolver.Distribution{}
	want.DurationBuckets[0] = 1                              // a negative duration counts as the fastest
	want.DurationBuckets[3] = 1                              // 3ms is above 2.5ms and below 5ms
	want.DurationBuckets[resolver.DurationBucketCount-1] = 1 // above the last bound
	want.Reasons[resolver.ReasonCircuitOpen] = 2             //
	want.Reasons[resolver.ReasonNone] = 1                    // a reason that is not one is "none"

	assert.Equal(t, want, counters.Distribution())
	assert.Len(t, resolver.DurationBounds(), resolver.DurationBucketCount-1)
}

func TestCountersIgnoreNegativeValues(t *testing.T) {
	t.Parallel()

	counters := &resolver.Counters{}
	counters.ObserveCall(
		resolver.CallObservation{
			Lookups:        -1,
			Hits:           -1,
			Misses:         -1,
			Coalesced:      -1,
			ShortCircuited: -1,
			Unknown:        -1,
			Duration:       -1,
		},
	)

	assert.Equal(t, resolver.Stats{Calls: 1}, counters.Snapshot())
}

func TestContainsConcurrentCallers(t *testing.T) {
	t.Parallel()

	store := betaStore()
	res := newResolver(t, store, &resolver.Options{})

	const callers = 16

	var wg sync.WaitGroup

	got := make([][]segment.State, callers)
	errs := make([]error, callers)

	for caller := range callers {
		wg.Go(func() {
			lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, idZed)}
			errs[caller] = res.Contains(context.Background(), lookups)
			got[caller] = states(lookups)
		})
	}

	wg.Wait()

	for caller := range callers {
		require.NoError(t, errs[caller])
		assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, got[caller])
	}
}
