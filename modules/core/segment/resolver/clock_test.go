package resolver_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	stressSeed         = 20260726
	stressIDs          = 64
	stressWorkers      = 8
	defaultStressLoops = 300
)

// stepClock is the clock of one resolver: it only moves when the test advances it.
type stepClock struct {
	now time.Time
	mu  sync.Mutex
}

// deadlineStore records how long the context of its call has left.
type deadlineStore struct {
	segment.NoCapabilities

	*fakeStore

	left    time.Duration
	hasLeft bool
}

// gatedLifecycle is a store whose Init and Exists wait on a gate, and that records what reaches it.
type gatedLifecycle struct {
	*fakeStore

	existsEntered chan struct{}
	existsGate    chan struct{}
	events        []string
	mu            sync.Mutex
}

func newStepClock() *stepClock { return &stepClock{now: clocktest.Instant()} }

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *stepClock) Advance(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(by)
}

func TestResolver_Contains_CacheLifetime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		id          string
		opts        resolver.Options
		advance     time.Duration
		wantCalls   int
		wantEntries int
		wantState   segment.State
	}{
		{
			name: "a member just before the default TTL", id: idAlice, advance: resolver.DefaultTTL - 1,
			wantState: segment.Member, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a member at the default TTL", id: idAlice, advance: resolver.DefaultTTL,
			wantState: segment.Member, wantCalls: 2, wantEntries: 1,
		},
		{
			name: "a non member just before the default negative TTL", id: idZed,
			advance: resolver.DefaultNegativeTTL - 1, wantState: segment.NotMember, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a non member at the default negative TTL", id: idZed, advance: resolver.DefaultNegativeTTL,
			wantState: segment.NotMember, wantCalls: 2, wantEntries: 1,
		},
		{
			name: "a member just before its own TTL", id: idAlice, advance: time.Minute - 1,
			opts:      resolver.Options{Default: resolver.SegmentOptions{TTL: time.Minute}},
			wantState: segment.Member, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a member at its own TTL", id: idAlice, advance: time.Minute,
			opts:      resolver.Options{Default: resolver.SegmentOptions{TTL: time.Minute}},
			wantState: segment.Member, wantCalls: 2, wantEntries: 1,
		},
		{
			name: "a segment that the options do not name takes the default settings", id: idAlice,
			opts: resolver.Options{
				Segments: map[string]resolver.SegmentOptions{"other": {TTL: time.Second}},
				Default:  resolver.SegmentOptions{TTL: time.Minute},
			},
			advance: time.Second, wantState: segment.Member, wantCalls: 1, wantEntries: 1,
		},
		{
			name: "a segment that the options name takes its own settings", id: idAlice,
			opts: resolver.Options{
				Segments: map[string]resolver.SegmentOptions{segBeta: {TTL: time.Second}},
				Default:  resolver.SegmentOptions{TTL: time.Minute},
			},
			advance: time.Second, wantState: segment.Member, wantCalls: 2, wantEntries: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newStepClock()
			store := betaStore()
			tt.opts.Now = clk.Now
			res := newResolver(t, store, &tt.opts)

			first := []segment.Lookup{lk(segBeta, tt.id)}
			require.NoError(t, res.Contains(context.Background(), first))

			clk.Advance(tt.advance)

			second := []segment.Lookup{lk(segBeta, tt.id)}
			require.NoError(t, res.Contains(context.Background(), second))

			assert.Equal(t, []segment.State{tt.wantState}, states(second))
			assert.Len(t, store.callList(), tt.wantCalls)
			assert.Equal(t, tt.wantEntries, res.Status().Segments[segBeta].Entries)
		})
	}
}

func TestResolver_Contains_BreakerCooldown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr       error
		name          string
		opts          resolver.Options
		failures      int
		advance       time.Duration
		wantCalls     int
		wantOpened    uint64
		wantHalfOpen  uint64
		wantClosed    uint64
		wantBreaker   resolver.BreakerState
		healBeforeTry bool
	}{
		{
			name: "four failures leave the breaker closed", failures: 3,
			wantBreaker: resolver.BreakerClosed, wantErr: errStore, wantCalls: 4,
		},
		{
			name: "the default threshold opens the breaker", failures: 5,
			wantErr: resolver.ErrCircuitOpen, wantBreaker: resolver.BreakerOpen, wantCalls: 5, wantOpened: 1,
		},
		{
			name: "the breaker is still open just before the default cool-down", failures: 5,
			advance: resolver.DefaultBreakerCooldown - 1, wantErr: resolver.ErrCircuitOpen,
			wantBreaker: resolver.BreakerOpen, wantCalls: 5, wantOpened: 1,
		},
		{
			name: "a probe goes through at the default cool-down and fails again", failures: 5,
			advance: resolver.DefaultBreakerCooldown, wantErr: errStore, wantBreaker: resolver.BreakerOpen,
			wantCalls: 6, wantOpened: 2, wantHalfOpen: 1,
		},
		{
			name: "a probe that succeeds closes the breaker", failures: 5, healBeforeTry: true,
			advance: resolver.DefaultBreakerCooldown, wantBreaker: resolver.BreakerClosed, wantCalls: 6,
			wantOpened: 1, wantHalfOpen: 1, wantClosed: 1,
		},
		{
			name: "a threshold and a cool-down of its own", failures: 1, healBeforeTry: true, advance: time.Minute,
			opts: resolver.Options{
				Default: resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Minute},
			},
			wantBreaker: resolver.BreakerClosed, wantCalls: 2, wantOpened: 1, wantHalfOpen: 1, wantClosed: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := newStepClock()
			counters := &resolver.Counters{}
			store := betaStore()
			store.Fail()

			tt.opts.Now = clk.Now
			tt.opts.Observer = counters
			tt.opts.Default.NoCache = true
			res := newResolver(t, store, &tt.opts)

			for i := range tt.failures {
				err := res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
				require.ErrorIs(t, err, errStore, "failure %d", i)
			}

			clk.Advance(tt.advance)

			if tt.healBeforeTry {
				store.Heal()
			}

			lookups := []segment.Lookup{lk(segBeta, idAlice)}
			err := res.Contains(context.Background(), lookups)

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, []segment.State{segment.Member}, states(lookups))
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}

			stats := counters.Snapshot()

			assert.Equal(t, tt.wantBreaker, res.Status().Segments[segBeta].Breaker)
			assert.Len(t, store.callList(), tt.wantCalls)
			assert.Equal(t, tt.wantOpened, stats.BreakerOpened)
			assert.Equal(t, tt.wantHalfOpen, stats.BreakerHalfOpened)
			assert.Equal(t, tt.wantClosed, stats.BreakerClosed)
		})
	}
}

func (s *deadlineStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	deadline, ok := ctx.Deadline()

	s.mu.Lock()
	s.left, s.hasLeft = time.Until(deadline), ok
	s.mu.Unlock()

	return s.fakeStore.Contains(ctx, lookups)
}

func TestResolver_Contains_CallTimeout(t *testing.T) {
	t.Parallel()

	const slack = time.Second // what the real time may take between the call and the read of its deadline

	tests := []struct {
		name        string
		opts        resolver.Options
		wantTimeout time.Duration
	}{
		{name: "the default", wantTimeout: resolver.DefaultCallTimeout},
		{name: "its own", opts: resolver.Options{CallTimeout: time.Hour}, wantTimeout: time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &deadlineStore{fakeStore: betaStore()}
			res := newResolver(t, store, &tt.opts)

			require.NoError(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))

			store.mu.Lock()
			defer store.mu.Unlock()

			assert.True(t, store.hasLeft, "the call has a deadline")
			assert.LessOrEqual(t, store.left, tt.wantTimeout)
			assert.Greater(t, store.left, tt.wantTimeout-slack)
		})
	}
}

// deafStore returns a store that never returns until the test ends: it ignores its context.
func deafStore(t *testing.T) *fakeStore {
	t.Helper()

	store := betaStore()
	store.gate = gateFor(t)
	store.entered = make(chan struct{}, 16)
	store.deaf = true

	return store
}

func TestStuckCallsAreBreakerFailuresWhenTheyBecomeOverdue(t *testing.T) {
	t.Parallel()

	store := deafStore(t)
	res := newResolver(t, store, &resolver.Options{
		CallTimeout: time.Nanosecond,
		MaxOverdue:  100,
		Segments:    map[string]resolver.SegmentOptions{segBeta: {BreakerFailures: 2, NoCache: true}},
	})

	for round, id := range []string{"a", "b"} {
		lookups := []segment.Lookup{lk(segBeta, id)}

		err := res.Contains(context.Background(), lookups)

		require.ErrorIs(t, err, resolver.ErrWaiting, "round %d", round)
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))

		awaitEntered(t, store.entered, store.gate) // the call is in the store, and it does not return

		want := round + 1

		require.Eventually(t, func() bool { return res.Status().Overdue == want }, eventuallyWait, eventuallyTick)
	}

	assert.Equal(
		t,
		resolver.BreakerOpen,
		res.Status().Segments[segBeta].Breaker,
		"two overdue calls opened the breaker",
	)

	third := []segment.Lookup{lk(segBeta, "c")}
	err := res.Contains(context.Background(), third)

	require.ErrorIs(t, err, resolver.ErrCircuitOpen)
	assert.Equal(t, []segment.State{segment.Unknown}, states(third))
	assert.Equal(
		t,
		[][]string{{"beta:a"}, {"beta:b"}},
		store.callList(),
		"no call for the third id while the others are stuck",
	)
}

func TestTooManyOverdueCallsStopNewOnes(t *testing.T) {
	t.Parallel()

	store := deafStore(t)
	rec := &segRecorder{}
	res := newResolver(t, store, &resolver.Options{
		CallTimeout: time.Nanosecond,
		MaxOverdue:  2,
		Observer:    rec,
		Default:     resolver.SegmentOptions{NoBreaker: true, NoCache: true},
	})

	for _, id := range []string{"a", "b"} {
		require.ErrorIs(t, res.Contains(context.Background(), []segment.Lookup{lk(segBeta, id)}), resolver.ErrWaiting)

		awaitEntered(t, store.entered, store.gate)
	}

	require.Eventually(t, func() bool { return res.Status().Overdue == 2 }, eventuallyWait, eventuallyTick)

	third := []segment.Lookup{lk(segBeta, "c")}
	err := res.Contains(context.Background(), third)

	require.ErrorIs(t, err, resolver.ErrOverdue)
	assert.Equal(t, []segment.State{segment.Unknown}, states(third))
	assert.Equal(t, [][]string{{"beta:a"}, {"beta:b"}}, store.callList())

	_, segs := rec.observed()
	assert.Equal(t, resolver.ReasonOverdue, segs[len(segs)-1].Failure)
}

// Release opens the gate of Exists too, so that a test that ends early does not leave a call waiting.
func (g *gatedLifecycle) Release() {
	g.fakeStore.Release()

	select {
	case <-g.existsGate:
	default:
		if g.existsGate != nil {
			close(g.existsGate)
		}
	}
}

func (g *gatedLifecycle) Init(context.Context) error {
	g.record(evInit)

	return nil
}

func (g *gatedLifecycle) Exists(
	_ context.Context,
	names []string,
) ([]segment.State, error) {
	g.record(evExists)

	if g.existsEntered != nil {
		g.existsEntered <- struct{}{}

		<-g.existsGate
	}

	return make([]segment.State, len(names)), nil
}

// Capabilities states the behaviour of the fake.
func (g *gatedLifecycle) Capabilities() segment.Capabilities {
	return segment.Capabilities{Existencer: g, Initializer: g}
}

func (g *gatedLifecycle) record(event string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.events = append(g.events, event)
}

func (g *gatedLifecycle) seen() []string {
	g.mu.Lock()
	defer g.mu.Unlock()

	return append([]string{}, g.events...)
}

func TestInitAndExistsGoThroughTheShutdownAdmission(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		call       func(*resolver.Resolver) error
		wantEvents []string
	}{
		{
			name:       nameInit,
			call:       func(res *resolver.Resolver) error { return res.Init(context.Background()) },
			wantEvents: []string{evInit},
		},
		{
			name: nameExists,
			call: func(res *resolver.Resolver) error {
				_, err := res.Exists(context.Background(), []string{segBeta})
				if err != nil {
					return fmt.Errorf("exists: %w", err)
				}

				return nil
			},
			wantEvents: []string{evExists},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name+" reaches the store before Shutdown and not after", func(t *testing.T) {
			t.Parallel()

			store := &gatedLifecycle{fakeStore: betaStore()}
			res := newResolver(t, store, &resolver.Options{})

			require.NoError(t, tt.call(res))
			require.NoError(t, res.Shutdown(context.Background()))

			err := tt.call(res)

			require.ErrorIs(t, err, resolver.ErrClosed)
			assert.Equal(t, tt.wantEvents, store.seen(), "nothing reached the store after Shutdown")
		})
	}
}

func TestShutdownWaitsForAnExistsInFlight(t *testing.T) {
	t.Parallel()

	store := &gatedLifecycle{fakeStore: betaStore(), existsEntered: make(chan struct{}, 1), existsGate: gateFor(t)}
	res := newResolver(t, store, &resolver.Options{})

	var wg sync.WaitGroup

	var existsErr error

	wg.Go(func() {
		_, existsErr = res.Exists(context.Background(), []string{segBeta})
	})

	<-store.existsEntered

	ended, cancel := context.WithCancel(context.Background())
	cancel()

	err := res.Shutdown(ended)

	require.ErrorIs(t, err, resolver.ErrShutdown)
	assert.Equal(
		t,
		"resolver: shutdown ended before the calls in flight: 1 calls still running: context canceled",
		err.Error(),
	)

	close(store.existsGate)
	wg.Wait()

	require.NoError(t, existsErr)
	require.NoError(t, res.Shutdown(context.Background()))
}

// A lookup that comes after the deadline of a stuck call does not join that call: it starts a call of its own, once
// the breaker lets one through.
func TestResolver_Contains_DoesNotJoinAFlightPastItsDeadline(t *testing.T) {
	t.Parallel()

	clk := newStepClock()
	store := deafStore(t)
	res := newResolver(t, store, &resolver.Options{
		CallTimeout: time.Nanosecond,
		MaxOverdue:  100,
		Now:         clk.Now,
		Default:     resolver.SegmentOptions{BreakerFailures: 1, BreakerCooldown: time.Minute, NoCache: true},
	})

	first := []segment.Lookup{lk(segBeta, idAlice)}

	require.ErrorIs(t, res.Contains(context.Background(), first), resolver.ErrWaiting)
	awaitEntered(t, store.entered, store.gate) // the call is in the store, and it does not return
	require.Eventually(t, func() bool { return res.Status().Overdue == 1 }, eventuallyWait, eventuallyTick)

	// the cool-down has not passed: the breaker answers, the store is not asked
	refused := []segment.Lookup{lk(segBeta, idAlice)}

	require.ErrorIs(t, res.Contains(context.Background(), refused), resolver.ErrCircuitOpen)

	// after the cool-down the probe of the same id is a call of its own
	clk.Advance(time.Minute)

	retry := []segment.Lookup{lk(segBeta, idAlice)}

	require.ErrorIs(t, res.Contains(context.Background(), retry), resolver.ErrWaiting)
	awaitEntered(t, store.entered, store.gate)

	assert.Equal(t, [][]string{{callAlice}, {callAlice}}, store.callList(), "the retry reached the store")
	assert.Equal(t, uint64(0), res.Status().Segments[segBeta].Joined, "it did not join the stuck call")
}

// An existence check that ignores its deadline is overdue like a lookup: it counts toward MaxOverdue until it
// returns, and what it answers late says nothing about the segment.
func TestResolver_Contains_AStuckExistenceCheckTripsTheThreshold(t *testing.T) {
	t.Parallel()

	store := &hungExistsStore{gate: make(chan struct{}), entered: make(chan struct{}, 1)}
	res := newResolver(t, store, &resolver.Options{
		MaxOverdue: 1, ExistsTimeout: time.Nanosecond,
		Default: resolver.SegmentOptions{NoCache: true, NoBreaker: true},
	})

	// the store answers Unknown for this segment, so the resolver asks Exists, which does not return
	unknown := []segment.Lookup{lk(segBeta, idAlice)}

	require.NoError(t, res.Contains(context.Background(), unknown))

	var reached struct{}

	receive(t, store.entered, &reached, "the check never reached the store")
	require.Eventually(t, func() bool { return res.Status().Overdue == 1 }, eventuallyWait, eventuallyTick)

	// the threshold is reached: a lookup that needs a call is refused, and the store is not called
	refused := []segment.Lookup{lk(segOther, idAlice)}

	require.ErrorIs(t, res.Contains(context.Background(), refused), resolver.ErrOverdue)
	assert.Equal(t, []segment.State{segment.Unknown}, states(refused))
	assert.Equal(t, []string{callAlice}, store.callList(), "no call for the refused lookup")

	store.Release()

	require.Eventually(t, func() bool { return res.Status().Overdue == 0 }, eventuallyWait, eventuallyTick)

	// the late answer did not make the segment not loaded: the next lookup asks the store again
	again := []segment.Lookup{lk(segBeta, idAlice)}

	require.NoError(t, res.Contains(context.Background(), again))
	assert.Equal(t, []string{callAlice, callAlice}, store.callList())
}

// truth is what the store knows: an id is a member of a segment when its number is even (beta) or a multiple of
// three (gamma). Nothing changes it, so a resolver that answers must answer exactly this, or say Unknown.
func truth(seg string, number int) segment.State {
	member := false

	switch seg {
	case segBeta:
		member = number%2 == 0
	case segGamma:
		member = number%3 == 0
	}

	if member {
		return segment.Member
	}

	return segment.NotMember
}

func stressStore() *fakeStore {
	data := map[string]map[string]bool{segBeta: {}, segGamma: {}}

	for number := range stressIDs {
		id := "id" + strconv.Itoa(number)
		data[segBeta][id] = number%2 == 0
		data[segGamma][id] = number%3 == 0
	}

	return &fakeStore{data: data}
}

// TestDifferentialAgainstTheTruth hammers the resolver with random batches, failing stores, cancelled contexts and
// invalidations from several goroutines. Whatever it answers must be what the store knows. The number of rounds of
// each worker is SEGMENT_STRESS_ITERATIONS (a few hundred by default); the seed is fixed.
func TestDifferentialAgainstTheTruth(t *testing.T) {
	t.Parallel()

	loops := defaultStressLoops

	if env := os.Getenv("SEGMENT_STRESS_ITERATIONS"); env != "" {
		parsed, err := strconv.Atoi(env)
		require.NoError(t, err)

		loops = parsed
	}

	store := stressStore()
	res := newResolver(t, store, &resolver.Options{
		Default: resolver.SegmentOptions{MaxEntries: 40, Shards: 4, NoBreaker: true},
	})

	wrong := make([][]string, stressWorkers)

	var wg sync.WaitGroup

	for worker := range stressWorkers {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(stressSeed, uint64(worker)))

			for range loops {
				wrong[worker] = append(wrong[worker], stressRound(rng, res, store, worker)...)
			}
		})
	}

	wg.Wait()

	for worker := range stressWorkers {
		assert.Empty(t, wrong[worker], "worker %d", worker)
	}
}

// stressRound does one random operation and returns the answers that are wrong.
func stressRound(rng *rand.Rand, res *resolver.Resolver, store *fakeStore, worker int) []string {
	switch rng.IntN(12) {
	case 0:
		res.Invalidate([]string{segBeta, segGamma}[rng.IntN(2)])

		return nil
	case 1:
		if worker == 0 { // one worker flips the store between failing and healthy
			store.Fail()
		}

		return nil
	case 2:
		if worker == 0 {
			store.Heal()
		}

		return nil
	}

	lookups := make([]segment.Lookup, 1+rng.IntN(6))
	numbers := make([]int, len(lookups))

	for i := range lookups {
		numbers[i] = rng.IntN(stressIDs)
		lookups[i] = lk([]string{segBeta, segGamma}[rng.IntN(2)], "id"+strconv.Itoa(numbers[i]))
	}

	ctx, cancel := context.WithCancel(context.Background())
	if rng.IntN(8) == 0 {
		cancel() // some callers are gone before they start
	}

	defer cancel()

	//nolint:errcheck // test checks state or concurrency; return error not under test
	_ = res.Contains(ctx, lookups)

	var wrong []string

	for i := range lookups {
		if got := lookups[i].State; got != segment.Unknown && got != truth(lookups[i].Segment, numbers[i]) {
			wrong = append(wrong, lookups[i].Segment+":"+lookups[i].ID+" is "+got.String())
		}
	}

	return wrong
}

// The breaker of a resolver with no clock of its own runs on elapsed time: a step of the dates does not end the
// cool-down, and time that passes does.
func TestResolver_Contains_DefaultClockCooldownFollowsElapsedTime(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		store := betaStore()
		store.Fail()

		res := newResolver(t, store, &resolver.Options{
			Default: resolver.SegmentOptions{NoCache: true, BreakerFailures: 1, BreakerCooldown: time.Minute},
		})
		contains := func() error {
			return res.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
		}

		require.ErrorIs(t, contains(), errStore)
		require.ErrorIs(t, contains(), resolver.ErrCircuitOpen)

		control.StepWall(time.Hour)
		require.ErrorIs(t, contains(), resolver.ErrCircuitOpen, "dates that move do not end the cool-down")

		store.Heal()
		control.StepElapsed(time.Minute)
		require.NoError(t, contains(), "the probe goes through when the cool-down has passed")
		assert.Equal(t, resolver.BreakerClosed, res.Status().Segments[segBeta].Breaker)
	})
}
