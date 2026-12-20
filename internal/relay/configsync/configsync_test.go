package configsync_test

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

type versioned struct {
	service.UnorderedConfig

	modified time.Time
	etag     string
}

func (v versioned) ConfigETag() string        { return v.etag }
func (v versioned) ConfigModified() time.Time { return v.modified }

func TestFromRequestAndBehind(t *testing.T) {
	t.Parallel()

	served := versioned{etag: "abc", modified: time.Unix(1000, 0)}

	tests := []struct {
		name       string
		query      string
		wantNamed  bool
		wantBehind bool
	}{
		{name: "no query"},
		{name: "other parameters", query: "a=1&b=2"},
		{name: "the same etag", query: "flagConfigEtag=abc", wantNamed: true},
		{name: "another etag", query: "flagConfigEtag=def", wantNamed: true, wantBehind: true},
		{name: "the etag decides over the date", query: "flagConfigEtag=abc&flagConfigLastModified=2000",
			wantNamed: true},
		{name: "a newer date in seconds", query: "flagConfigLastModified=1001", wantNamed: true, wantBehind: true},
		{name: "the same date", query: "flagConfigLastModified=1000", wantNamed: true},
		{name: "an older date", query: "flagConfigLastModified=5", wantNamed: true},
		{name: "a newer ISO date", query: "flagConfigLastModified=1970-01-01T00:20:01Z", wantNamed: true,
			wantBehind: true},
		{name: "an older ISO date", query: "flagConfigLastModified=1970-01-01T00:00:01Z", wantNamed: true},
		{name: "a negative date is ignored", query: "flagConfigLastModified=-5"},
		{name: "a date that is not a date is ignored", query: "flagConfigLastModified=yesterday"},
		{name: "an empty etag is ignored", query: "flagConfigEtag="},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/ofrep/v1/evaluate/flags?"+tt.query,
				http.NoBody)

			target, named := configsync.FromRequest(req)
			assert.Equal(t, tt.wantNamed, named)
			assert.Equal(t, tt.wantBehind, target.Behind(served))
		})
	}
}

type countingRefresher struct {
	deadline atomic.Pointer[time.Time]
	err      atomic.Pointer[errBox]
	calls    atomic.Int64
}

func (c *countingRefresher) Refresh(ctx context.Context) (service.RefreshOutcome, error) {
	c.calls.Add(1)

	if deadline, ok := ctx.Deadline(); ok {
		c.deadline.Store(&deadline)
	}

	c.err.Store(&errBox{err: ctx.Err()})

	return service.RefreshOutcome{}, nil
}

type errBox struct{ err error }

// manualClock is the clock of a gate that a test moves.
type manualClock struct{ nanos atomic.Int64 }

func (m *manualClock) Now() time.Time { return time.Unix(0, m.nanos.Load()) }

func (m *manualClock) advance(d time.Duration) { m.nanos.Add(int64(d)) }

// timers are the slot timers of a gate: the test sees how long each waits for, and fires it.
type timers struct {
	armed chan time.Duration
	fired chan chan time.Time
}

func newTimers() *timers {
	return &timers{armed: make(chan time.Duration, 128), fired: make(chan chan time.Time, 128)}
}

func (t *timers) after(d time.Duration) <-chan time.Time {
	signal := make(chan time.Time, 1)

	t.armed <- d

	t.fired <- signal

	return signal
}

// fire fires the oldest timer that is armed.
func (t *timers) fire() { (<-t.fired) <- time.Time{} }

// startGate runs the gate for the test, as the server does, and stops it with the test: Run returns before the test
// ends, with no check left.
func startGate(t *testing.T, gate *configsync.Gate) *configsync.Gate {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		assert.NoError(t, gate.Run(ctx))
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	return gate
}

func newGate(t *testing.T, clk *manualClock, slots *timers) *configsync.Gate {
	t.Helper()

	return startGate(t, configsync.NewGateWith(clk.Now, slots.after))
}

func TestGateChecksAtOnceWhenASlotIsFree(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher countingRefresher
	)

	slots := newTimers()
	gate := newGate(t, &clk, slots)

	assert.True(t, gate.CheckNow(t.Context(), &refresher, ""))
	assert.EqualValues(t, 1, refresher.calls.Load())
	assert.Empty(t, slots.armed, "no timer was needed")
}

func TestGateBoundsTheWait(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher countingRefresher
	)

	gate := newGate(t, &clk, newTimers())

	require.True(t, gate.CheckNow(t.Context(), &refresher, ""))

	deadline := refresher.deadline.Load()
	require.NotNil(t, deadline, "the check has a deadline")
	assert.LessOrEqual(t, time.Until(*deadline), configsync.Wait)
	assert.Greater(t, time.Until(*deadline), configsync.Wait-time.Minute/2)
}

// A request that is behind never returns before a check that started after it arrived: when the slot is taken it
// waits for the next one, it is not answered from the state it found.
func TestGateWaitsForTheNextSlot(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher countingRefresher
	)

	slots := newTimers()
	gate := newGate(t, &clk, slots)

	require.True(t, gate.CheckNow(t.Context(), &refresher, ""))

	clk.advance(100 * time.Millisecond)

	result := make(chan bool, 1)

	go func() { result <- gate.CheckNow(t.Context(), &refresher, "") }()

	assert.Equal(t, configsync.MinInterval-100*time.Millisecond, <-slots.armed, "the wait is the rest of the interval")
	assert.EqualValues(t, 1, refresher.calls.Load(), "no check started before the slot")

	slots.fire()

	assert.True(t, <-result)
	assert.EqualValues(t, 2, refresher.calls.Load())
}

// The interval between two checks is the one the gate was given (server.configSync.minInterval); zero keeps the
// default.
func TestGateWithMinInterval(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		interval     time.Duration
		wantInterval time.Duration
	}{
		{name: "the default", interval: 0, wantInterval: configsync.MinInterval},
		{name: "a longer interval", interval: 30 * time.Second, wantInterval: 30 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				clk       manualClock
				refresher countingRefresher
			)

			slots := newTimers()
			gate := startGate(t, configsync.NewGateWith(clk.Now, slots.after).WithMinInterval(tt.interval))

			require.True(t, gate.CheckNow(t.Context(), &refresher, ""))

			result := make(chan bool, 1)

			go func() { result <- gate.CheckNow(t.Context(), &refresher, "") }()

			assert.Equal(t, tt.wantInterval, <-slots.armed, "the second check waits the whole interval")

			slots.fire()

			assert.True(t, <-result)
		})
	}
}

// Requests that arrive before the next check starts share it, so a burst costs one check.
func TestGateSharesTheCheckThatHasNotStarted(t *testing.T) {
	t.Parallel()

	const waiting = 49

	var (
		clk       manualClock
		wait      sync.WaitGroup
		refresher = &blockingRefresher{release: make(chan struct{}), entered: make(chan struct{}, 2)}
		results   = make(chan bool, waiting+1)
	)

	slots := newTimers()
	gate := newGate(t, &clk, slots)

	// the first request starts a check at once and waits for it
	wait.Go(func() { results <- gate.CheckNow(t.Context(), refresher, "") })
	<-refresher.entered

	for range waiting {
		wait.Go(func() { results <- gate.CheckNow(t.Context(), refresher, "") })
	}

	for range waiting {
		assert.Equal(t, configsync.MinInterval, <-slots.armed)
	}

	for range waiting {
		slots.fire()
	}

	close(refresher.release)
	wait.Wait()

	for range waiting + 1 {
		assert.True(t, <-results)
	}

	elapsed := clk.Now().Sub(time.Unix(0, 0))

	assert.EqualValues(t, 2, refresher.calls.Load(), "one check for the first request, one shared by the others")
	assert.LessOrEqual(t, refresher.calls.Load(), int64(elapsed/configsync.MinInterval)+2)
}

// A client that sends a made-up value on every request costs the flag sources at most one check per interval,
// and every request is answered within the bound.
func TestGateHostileClientBudget(t *testing.T) {
	t.Parallel()

	const requests = 50

	var (
		clk       manualClock
		refresher countingRefresher
	)

	// simulated time: a slot timer moves the clock to the slot and fires at once
	gate := startGate(t, configsync.NewGateWith(clk.Now, func(d time.Duration) <-chan time.Time {
		clk.advance(d)

		ch := make(chan time.Time, 1)
		ch <- time.Time{}

		return ch
	}))

	for range requests {
		assert.True(t, gate.CheckNow(t.Context(), &refresher, ""))
		clk.advance(10 * time.Millisecond)
	}

	elapsed := clk.Now().Sub(time.Unix(0, 0))
	assert.LessOrEqual(t, refresher.calls.Load(), int64(elapsed/configsync.MinInterval)+1,
		"checks <= elapsed / MinInterval + 1")
	assert.Equal(t, int64(requests), refresher.calls.Load(), "each request got a check of its own, one per slot")
}

func TestGateWaiterEndsWithItsContext(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher countingRefresher
	)

	slots := newTimers()
	gate := newGate(t, &clk, slots)

	require.True(t, gate.CheckNow(t.Context(), &refresher, ""))

	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan bool, 1)

	go func() { result <- gate.CheckNow(ctx, &refresher, "") }()

	<-slots.armed
	cancel()

	assert.False(t, <-result, "the wait ended with the context, the slot never came")
	assert.EqualValues(t, 1, refresher.calls.Load())
}

// The end of the wait of the request that runs a shared check does not end the wait of the others: each request is
// bounded by its own context, and the check goes on for the ones that still wait.
func TestGateWaitersAreBoundedByTheirOwnContext(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		counting  countingRefresher
		calls     atomic.Int64
		armedByN  = make(chan struct{}, 2)
		claimant  = make(chan time.Time, 1)
		follower  = make(chan time.Time, 1)
		refresher = &blockingRefresher{release: make(chan struct{}), entered: make(chan struct{}, 2)}
	)

	// the first slot timer is the one of the claimant: only that one fires
	gate := startGate(t, configsync.NewGateWith(clk.Now, func(time.Duration) <-chan time.Time {
		// count before the signal: the follower starts after the signal, so it always counts later
		isClaimant := calls.Add(1) == 1

		armedByN <- struct{}{}

		if isClaimant {
			return claimant
		}

		return follower
	}))

	require.True(t, gate.CheckNow(t.Context(), &counting, ""))
	clk.advance(100 * time.Millisecond)

	claimantCtx, cancel := context.WithCancel(t.Context())
	claimantResult := make(chan bool, 1)
	followerResult := make(chan bool, 1)

	go func() { claimantResult <- gate.CheckNow(claimantCtx, refresher, "") }()

	<-armedByN

	go func() { followerResult <- gate.CheckNow(t.Context(), refresher, "") }()

	<-armedByN

	claimant <- time.Time{}

	<-refresher.entered

	cancel()
	assert.False(t, <-claimantResult, "the claimant stopped waiting with its context")

	close(refresher.release)
	assert.True(t, <-followerResult, "the follower waited for the check that went on")
	assert.EqualValues(t, 1, refresher.calls.Load(), "one check for both")
}

type failingRefresher struct{ err error }

func (f failingRefresher) Refresh(context.Context) (service.RefreshOutcome, error) {
	return service.RefreshOutcome{}, f.err
}

func TestGateReportsAFailedCheck(t *testing.T) {
	t.Parallel()

	var clk manualClock

	gate := newGate(t, &clk, newTimers())

	assert.False(t, gate.CheckNow(t.Context(), failingRefresher{err: service.ErrNotPolling}, ""))
}

// blockingRefresher holds every check until it is released.
type blockingRefresher struct {
	release chan struct{}
	entered chan struct{}
	calls   atomic.Int64
}

func (b *blockingRefresher) Refresh(context.Context) (service.RefreshOutcome, error) {
	b.calls.Add(1)

	select {
	case b.entered <- struct{}{}:
	default:
	}

	<-b.release

	return service.RefreshOutcome{}, nil
}

// A gate on the clock and the timers of the process checks at once when a slot is free.
func TestNewGate_ChecksAtOnce(t *testing.T) {
	t.Parallel()

	var refresher countingRefresher

	gate := startGate(t, configsync.NewGate())

	assert.True(t, gate.CheckNow(t.Context(), &refresher, ""))
	assert.EqualValues(t, 1, refresher.calls.Load())
}

// A round that is claimed is checked whatever becomes of the request that claimed it, and the request that joined the
// round gets the result: the claimer leaves as soon as the check has started.
func TestGate_CheckNow_ClaimerLeavesJoinerKeepsTheResult(t *testing.T) {
	t.Parallel()

	var clk manualClock

	slots := newTimers()
	gate := newGate(t, &clk, slots)
	refresher := &blockingRefresher{release: make(chan struct{}), entered: make(chan struct{}, 1)}

	// a first check, so that the next round waits for its slot
	first := &countingRefresher{}
	require.True(t, gate.CheckNow(t.Context(), first, ""))

	claimerCtx, leave := context.WithCancel(t.Context())
	defer leave()

	claimer := make(chan bool, 1)
	joiner := make(chan bool, 1)

	go func() { claimer <- gate.CheckNow(claimerCtx, refresher, "") }()

	<-slots.armed

	go func() { joiner <- gate.CheckNow(t.Context(), refresher, "") }()

	<-slots.armed

	slots.fire() // the oldest timer is the claimer's: it claims

	<-refresher.entered
	leave()

	assert.False(t, <-claimer, "the claimer left")

	close(refresher.release)

	assert.True(t, <-joiner, "the joiner gets the result of the check")
	assert.EqualValues(t, 1, refresher.calls.Load(), "one check for both")
}

// A claim that is made before Run starts is kept: the check runs when Run starts, though the claimer is gone.
func TestGate_Run_StartsTheCheckClaimedBefore(t *testing.T) {
	t.Parallel()

	var clk manualClock

	gate := configsync.NewGateWith(clk.Now, newTimers().after)
	refresher := &blockingRefresher{release: make(chan struct{}), entered: make(chan struct{}, 1)}

	gone, leave := context.WithCancel(t.Context())
	leave()

	assert.False(t, gate.CheckNow(gone, refresher, ""), "the claimer left")
	assert.Zero(t, refresher.calls.Load(), "no check runs before Run")

	close(refresher.release)
	startGate(t, gate)

	<-refresher.entered
	assert.EqualValues(t, 1, refresher.calls.Load())
}

// A gate that has not started does not consume the interval of the checks: the next request is not held back.
func TestGate_CheckNow_NotRunningKeepsTheInterval(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher countingRefresher
	)

	slots := newTimers()
	gate := configsync.NewGateWith(clk.Now, slots.after)

	gone, leave := context.WithCancel(t.Context())
	leave()

	for range 2 {
		assert.False(t, gate.CheckNow(gone, &refresher, ""))
	}

	assert.Empty(t, slots.armed, "no request waited for a slot")
	assert.Zero(t, refresher.calls.Load())
}

// A gate that has stopped answers false at once, whatever the request, and starts nothing.
func TestGate_CheckNow_Stopped(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher countingRefresher
	)

	slots := newTimers()
	gate := configsync.NewGateWith(clk.Now, slots.after)

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- gate.Run(ctx) }()

	require.True(t, gate.CheckNow(t.Context(), &refresher, "")) // running: a check
	stop()
	require.NoError(t, <-done)

	assert.False(t, gate.CheckNow(t.Context(), &refresher, ""), "a live request does not wait for a gate that stopped")
	assert.EqualValues(t, 1, refresher.calls.Load())
	assert.Empty(t, slots.armed)
}

// A gate runs once: a second Run is an error, not a panic, and the first keeps running.
func TestGate_Run_Twice(t *testing.T) {
	t.Parallel()

	var (
		clk       manualClock
		refresher countingRefresher
	)

	gate := startGate(t, configsync.NewGateWith(clk.Now, newTimers().after))

	require.True(t, gate.CheckNow(t.Context(), &refresher, "")) // the first Run is running

	require.ErrorIs(t, gate.Run(t.Context()), configsync.ErrRunTwice)
	clk.advance(configsync.MinInterval)
	assert.True(t, gate.CheckNow(t.Context(), &refresher, ""), "the first one keeps running")
}

// CheckNow callers arriving before Run starts coalesce into a single queued check when Run begins.
func TestGate_CheckNow_IdleCoalescing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		callers       int
		wantRefreshes int64
		wantAllOK     bool
	}{
		{name: "single idle caller", callers: 1, wantRefreshes: 1, wantAllOK: true},
		{name: "multiple idle callers coalesce", callers: 4, wantRefreshes: 1, wantAllOK: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				var clk manualClock

				gate := configsync.NewGateWith(clk.Now, newTimers().after)
				refresher := &blockingRefresher{
					release: make(chan struct{}),
					entered: make(chan struct{}, tt.callers),
				}

				results := make(chan bool, tt.callers)

				for range tt.callers {
					go func() {
						results <- gate.CheckNow(t.Context(), refresher, "")
					}()
				}

				synctest.Wait()
				close(refresher.release)

				runCtx, stopRun := context.WithCancel(t.Context())
				runDone := make(chan error, 1)

				go func() {
					runDone <- gate.Run(runCtx)
				}()

				for range tt.callers {
					assert.Equal(t, tt.wantAllOK, <-results)
				}

				assert.Equal(t, tt.wantRefreshes, refresher.calls.Load())

				stopRun()
				require.NoError(t, <-runDone)
			})
		})
	}
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (c *countingRefresher) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return c.Refresh(ctx)
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (f failingRefresher) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return f.Refresh(ctx)
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (b *blockingRefresher) RefreshFlagSet(ctx context.Context, _ string) (service.RefreshOutcome, error) {
	return b.Refresh(ctx)
}

// A request that joins between the state change of Run and the start of the check that was queued before Run must not
// get a free slot: under a frozen clock no slot is ever free again after the first check, so a gate runs one check.
//
// The gate bounds each request by the real [configsync.Wait], which a frozen clock cannot move. A request that hits
// that bound before every request has decided (armed its slot timer, or been answered) makes the round void, because
// its decision was not observed: the round is discarded and run again with a new gate. Rounds run a few at a time, so
// a starved runner does not stall them.
func TestGateNoSecondCheckWhenARequestJoinsWhileRunStarts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// sets are the flag sets of the requests: the request claiming before Run asks for the first, the others take
		// them in turn
		sets    []string
		gates   int
		callers int
		// wantGatesOffCount is how many gates ran a number of checks of a flag set other than one: under a frozen
		// clock no slot is free again after the first check, and every flag set that asked has its one check
		wantGatesOffCount int
	}{
		{name: "few callers", gates: 4000, callers: 2, sets: []string{"a"}},
		{name: "many callers", gates: 4000, callers: 8, sets: []string{"a"}},
		{name: "two flag sets, one check each", gates: 4000, callers: 6, sets: []string{"a", "b"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				clk       manualClock
				off       atomic.Int64
				all       sync.WaitGroup
				ctx, stop = context.WithCancel(t.Context())
				slots     = make(chan struct{}, gateRounds)
			)

			defer stop()

			for range tt.gates {
				slots <- struct{}{}

				all.Go(func() {
					defer func() { <-slots }()

					for {
						if oneGateRound(ctx, t, &clk, tt.sets, tt.callers, &off) {
							return
						}
					}
				})
			}

			all.Wait()

			assert.EqualValues(t, tt.wantGatesOffCount, off.Load(), "gates that did not run one check per flag set")
		})
	}
}

// gateRounds is how many gates the stress test runs at once.
const gateRounds = 16

// oneGateRound runs one gate with a request that claims before Run starts and callers that join while it starts. It
// adds to off when the gate ran no check or a second check of a flag set, and reports false when a request timed out
// before every request had decided (the round says nothing and is run again).
func oneGateRound(
	ctx context.Context, t *testing.T, clk *manualClock, sets []string, callers int, off *atomic.Int64,
) bool {
	t.Helper()

	var (
		refresher setRefresher
		decided   atomic.Int64
		ready     = make(chan struct{})
		voided    = make(chan struct{})
		readyOnce sync.Once
		voidOnce  sync.Once
		running   = make(chan struct{})
		waiting   sync.WaitGroup
		total     = int64(callers + 1)
	)

	// a request decides once: it armed its slot timer (a timer of a frozen clock never fires, so it waits for the
	// end), or it was answered
	decide := func() {
		if decided.Add(1) == total {
			readyOnce.Do(func() { close(ready) })
		}
	}

	gate := configsync.NewGateWith(clk.Now, func(time.Duration) <-chan time.Time {
		decide()

		return make(chan time.Time)
	})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	call := func(flagSet string) {
		defer waiting.Done()

		if gate.CheckNow(ctx, &refresher, flagSet) {
			decide()

			return
		}

		// before the end of the round only a request that hit the real bound answers false
		select {
		case <-ready:
		default:
			voidOnce.Do(func() { close(voided) })
		}
	}

	waiting.Add(1)

	go call(sets[0])

	go func() {
		defer close(running)

		assert.NoError(t, gate.Run(runCtx))
	}()

	for i := range callers {
		waiting.Add(1)

		go call(sets[i%len(sets)])
	}

	select {
	case <-ready:
	case <-voided:
	}

	cancel()
	<-running
	waiting.Wait()

	select {
	case <-voided:
		return false
	default:
	}

	if !refresher.onePerSet(sets) {
		off.Add(1)
	}

	return true
}

// setRefresher counts the checks by flag set.
type setRefresher struct {
	calls map[string]int
	mu    sync.Mutex
}

func (*setRefresher) Refresh(context.Context) (service.RefreshOutcome, error) {
	return service.RefreshOutcome{}, nil
}

func (r *setRefresher) RefreshFlagSet(_ context.Context, flagSet string) (service.RefreshOutcome, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.calls == nil {
		r.calls = map[string]int{}
	}

	r.calls[flagSet]++

	return service.RefreshOutcome{}, nil
}

// onePerSet reports whether each of the flag sets had exactly one check, and no other flag set had any.
func (r *setRefresher) onePerSet(sets []string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	want := map[string]int{}
	for _, one := range sets {
		want[one] = 1
	}

	return maps.Equal(want, r.calls)
}
