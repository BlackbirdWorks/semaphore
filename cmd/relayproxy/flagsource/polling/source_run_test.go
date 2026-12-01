package polling_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// waitScheduler is the scheduler of the tests: each wait reports its length and blocks until the test lets it go, until
// the source is nudged, or until the context ends.
type waitScheduler struct {
	waits   chan time.Duration
	release chan struct{}
}

func newWaitScheduler() *waitScheduler {
	return &waitScheduler{waits: make(chan time.Duration, 16), release: make(chan struct{})}
}

func (s *waitScheduler) Wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	s.waits <- d

	select {
	case <-ctx.Done():
		return fmt.Errorf("test scheduler: %w", context.Cause(ctx))
	case <-s.release:
		return nil
	case <-wake:
		return nil
	}
}

// running starts Run on a source and returns what the test needs to drive and stop it.
type running struct {
	out    chan flagsource.Event
	done   chan error
	cancel context.CancelFunc
}

func start(t *testing.T, src *polling.Source) *running {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	run := &running{out: make(chan flagsource.Event, 64), done: make(chan error, 1), cancel: cancel}

	go func() { run.done <- src.Run(ctx, run.out) }()

	t.Cleanup(cancel)

	return run
}

func (r *running) stop(t *testing.T) {
	t.Helper()

	r.cancel()
	require.NoError(t, <-r.done, "Run ends with its context and reports no error")
}

func TestSource_Run_PassesAndWaits(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter, c.PollInterval = sched, true, 10*time.Second
	})

	run := start(t, src)

	// the first pass runs at once, then the source waits one interval
	assert.Equal(t, 10*time.Second, <-sched.waits)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(drain(run.out)))

	// a pass that fails makes the next wait longer (the interval doubles), and sends nothing
	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	sched.release <- struct{}{}

	assert.Equal(t, 20*time.Second, <-sched.waits)
	assert.Empty(t, drain(run.out))
	assert.Equal(t, uint64(1), src.Stats().Failures)

	// the store is back: the wait is the interval again
	store.mu.Lock()
	store.failList = false
	store.mu.Unlock()

	sched.release <- struct{}{}

	assert.Equal(t, 10*time.Second, <-sched.waits)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(drain(run.out)))

	run.stop(t)
}

func drain(out chan flagsource.Event) []flagsource.Event {
	var events []flagsource.Event

	for {
		select {
		case ev := <-out:
			events = append(events, ev)
		default:
			return events
		}
	}
}

func TestSource_RefreshAndNudge(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.Scheduler, c.DisableJitter = sched, true })

	run := start(t, src)

	<-sched.waits
	drain(run.out)

	// a refresh asks for a pass that starts after the call and returns when it ended
	store.put(fileA, flagFile(2))
	require.NoError(t, src.Refresh(t.Context()))
	assert.Equal(t, uint64(2), src.Stats().Passes)

	events := drain(run.out)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagFile(2), string(events[0].Files[0].Bytes))

	// a nudge asks for a pass too, and tells that it will run
	<-sched.waits

	store.put(fileA, flagFile(3))

	assert.True(t, src.Nudge())
	assert.Equal(t, polling.DefaultPollInterval, <-sched.waits)
	assert.Equal(t, uint64(3), src.Stats().Passes)

	// a source that waits after a failed pass drops a nudge, so a notification never makes it poll a failing store;
	// a refresh still runs
	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	require.Error(t, src.Refresh(t.Context()))
	<-sched.waits

	assert.False(t, src.Nudge())

	run.stop(t)
}

// A request for a pass that came before a pass started is answered by that pass: no second pass is left behind.
func TestSource_NudgeIsAnsweredByThePassThatStartsAfterIt(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.Scheduler, c.DisableJitter = sched, true })

	require.True(t, src.Nudge())

	out := make(chan flagsource.Event, 64)

	require.NoError(t, src.Poll(t.Context(), out))
	assert.Equal(t, uint64(1), src.Stats().Passes)

	run := start(t, src)

	// the first pass of Run, and then it waits: the nudge was spent by the pass before, so nothing wakes it
	<-sched.waits
	assert.Equal(t, uint64(2), src.Stats().Passes)

	// a refresh runs one pass of its own, and the count is exact
	require.NoError(t, src.Refresh(t.Context()))
	assert.Equal(t, uint64(3), src.Stats().Passes)

	run.stop(t)
}

// An event is never dropped: a pass that finds the channel full waits for room, and ends with its context.
func TestSource_Poll_BackPressure(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, nil)

	out := make(chan flagsource.Event)
	done := make(chan error, 1)

	go func() { done <- src.Poll(t.Context(), out) }()

	first := <-out
	assert.Equal(t, flagsource.KindSet, first.Kind)

	select {
	case err := <-done:
		require.FailNow(t, "the pass ended while an event was not taken", "%v", err)
	default:
	}

	assert.Equal(t, flagsource.KindPass, (<-out).Kind)
	require.NoError(t, <-done)
	assert.Equal(t, uint64(1), src.Stats().Passes)

	// a full channel and a context that ends: the pass stops with the error of the context and counts no pass
	ctx, cancel := context.WithCancel(t.Context())

	changed := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "b.yaml": setA})
	other := newSource(t, changed, nil)

	go func() { done <- other.Poll(ctx, make(chan flagsource.Event)) }()

	cancel()

	require.ErrorIs(t, <-done, context.Canceled)
	assert.Equal(t, uint64(0), other.Stats().Passes)
}

func TestSource_SetSources(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		fileA: flagFile(1), setsPrefix + "a.yaml": setA, "other/b.yaml": setA,
	})
	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

	// a source on a connection that is not known is refused and nothing changes
	_, err = src.SetSources([]polling.SourceSpec{{Connection: "elsewhere"}})
	require.ErrorIs(t, err, polling.ErrUnknownConnection)

	// the same places are no change
	changed, err := src.SetSources([]polling.SourceSpec{sourceSpec()})
	require.NoError(t, err)
	assert.False(t, changed)

	// the new places are used by the next pass: the flag set file below the old place is gone
	changed, err = src.SetSources([]polling.SourceSpec{{Connection: connSrc, Prefix: "other"}})
	require.NoError(t, err)
	assert.True(t, changed)

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindGone, flagsource.KindPass}, kinds(events))
}

// A second Run while one runs is refused, and a Run that ended can be started again.
func TestSource_Run_Twice(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.Scheduler, c.DisableJitter = sched, true })

	run := start(t, src)

	<-sched.waits

	require.ErrorIs(t, src.Run(t.Context(), make(chan flagsource.Event, 4)), polling.ErrRunning)

	run.stop(t)

	again := start(t, src)

	<-sched.waits

	again.stop(t)
}
