package manifestreader

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const refreshBound = 10 * time.Second

// notFoundStore answers every request with ErrNotFound.
type notFoundStore struct{}

func (notFoundStore) Get(context.Context, GetRequest) (Object, error) { return Object{}, ErrNotFound }

// announcingScheduler tells the test that the reader is about to wait, then waits as the scheduler it wraps.
type announcingScheduler struct {
	inner   Scheduler
	waiting chan struct{}
}

func (a *announcingScheduler) Wait(ctx context.Context, d time.Duration) error {
	a.waiting <- struct{}{}

	return a.inner.Wait(ctx, d)
}

// gatedStore answers every request with ErrNotFound, and holds the ones after the first until the test releases them.
type gatedStore struct {
	entered chan struct{}
	release chan struct{}
	gets    atomic.Int64
}

func (s *gatedStore) Get(context.Context, GetRequest) (Object, error) {
	if s.gets.Add(1) > 1 {
		s.entered <- struct{}{}

		<-s.release
	}

	return Object{}, ErrNotFound
}

func startRefreshReader(t *testing.T, store ObjectStore) *Reader {
	t.Helper()

	reader, err := New(store, &Config{ManifestKey: "m", Connection: "c", DisableJitter: true})
	require.NoError(t, err)

	announce := &announcingScheduler{inner: reader.sched, waiting: make(chan struct{}, 8)}
	reader.sched = announce

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- reader.Run(ctx) }()

	t.Cleanup(func() {
		cancel()

		select {
		case runErr := <-done:
			assert.NoError(t, runErr)
		case <-time.After(refreshBound):
			assert.Fail(t, "Run did not stop")
		}
	})

	select {
	case <-announce.waiting:
	case <-time.After(refreshBound):
		require.FailNow(t, "the reader did not end its first round")
	}

	return reader
}

// Calls that arrive while a refresh round runs are served by the next round, and share it: the round that runs read
// the manifest before they arrived. The first call, the second round and the third one are three rounds in all.
func TestRefreshCallsDuringARoundShareTheNextRound(t *testing.T) {
	t.Parallel()

	const callers = 3

	store := &gatedStore{entered: make(chan struct{}, 4), release: make(chan struct{})}
	reader := startRefreshReader(t, store)

	results := make(chan RefreshResult, callers+1)

	var wg sync.WaitGroup

	wg.Go(func() {
		result, err := reader.Refresh(t.Context())
		assert.NoError(t, err)

		results <- result
	})

	select {
	case <-store.entered:
	case <-time.After(refreshBound):
		require.FailNow(t, "the refresh round did not start")
	}

	for range callers {
		wg.Go(func() {
			result, err := reader.Refresh(t.Context())
			assert.NoError(t, err)

			results <- result
		})
	}

	require.Eventually(t, func() bool {
		reader.refresh.mu.Lock()
		defer reader.refresh.mu.Unlock()

		return reader.refresh.pending != nil && reader.refresh.pending.waiters == callers
	}, refreshBound, time.Millisecond, "the callers joined the next round")

	close(store.release)
	wg.Wait()
	close(results)

	for result := range results {
		assert.Equal(t, PollNotFound, result.Poll.Result)
		assert.Equal(t, ReasonMissing, result.Poll.Reason)
		assert.False(t, result.Changed)
		assert.Equal(t, uint64(0), result.Generation)
	}

	assert.Equal(t, int64(3), store.gets.Load(), "the first round, the one that runs, and one shared round after it")
}

// A refresh before Run and after it ended is refused, and a refresh whose context ends stops waiting.
func TestRefreshWhenNotPolling(t *testing.T) {
	t.Parallel()

	reader, err := New(notFoundStore{}, &Config{ManifestKey: "m", Connection: "c", DisableJitter: true})
	require.NoError(t, err)

	_, err = reader.Refresh(t.Context())
	require.ErrorIs(t, err, ErrNotPolling, "before Run")

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- reader.Run(ctx) }()

	cancel()

	select {
	case runErr := <-done:
		require.NoError(t, runErr)
	case <-time.After(refreshBound):
		require.FailNow(t, "Run did not stop")
	}

	_, err = reader.Refresh(t.Context())
	require.ErrorIs(t, err, ErrNotPolling, "after Run")
}

func TestRefreshStopsWaitingWithItsContext(t *testing.T) {
	t.Parallel()

	store := &gatedStore{entered: make(chan struct{}, 4), release: make(chan struct{})}
	reader := startRefreshReader(t, store)

	ctx, cancel := context.WithCancel(t.Context())
	errs := make(chan error, 1)

	go func() {
		_, err := reader.Refresh(ctx)
		errs <- err
	}()

	select {
	case <-store.entered:
	case <-time.After(refreshBound):
		require.FailNow(t, "the refresh round did not start")
	}

	cancel()

	select {
	case err := <-errs:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(refreshBound):
		require.FailNow(t, "Refresh did not stop with its context")
	}

	close(store.release)
}

// The signal of the refresher is derived from the registered callers: a round that takes the callers spends it, a
// round that ends with callers pending reports it and leaves no signal behind (the loop starts the next round at
// once), and a round that ends with nobody pending reports none. No round runs because of a signal alone.
func TestRefresherSignalFollowsTheRegisteredCalls(t *testing.T) {
	t.Parallel()

	register := func(trigger *refresher) {
		trigger.mu.Lock()
		defer trigger.mu.Unlock()

		trigger.pending = &refreshCall{done: make(chan struct{}), waiters: 1}
		trigger.wake <- struct{}{}
	}

	trigger := newRefresher()
	result := RefreshResult{}

	// callers registered before the round are served by it, and their signal is spent
	register(trigger)
	trigger.begin()
	assert.Empty(t, trigger.wake, "the signal of the calls the round serves is spent")

	// a caller registered while the round runs: the round ends, reports it, and the next one starts at once
	register(trigger)
	assert.True(t, trigger.complete(&result), "a caller waits for the next round")
	assert.Empty(t, trigger.wake, "no signal is left to start a second round")

	// the next round serves it; nobody is left
	trigger.begin()
	assert.False(t, trigger.complete(&result), "nobody waits")
	assert.Empty(t, trigger.wake, "no signal without a registered caller")
}
