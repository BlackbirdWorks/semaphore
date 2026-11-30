package manifestreader_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// notFoundStore answers every request with ErrNotFound.
type notFoundStore struct{ manifestreader.NoLifecycle }

func (notFoundStore) Get(context.Context, manifestreader.GetRequest) (manifestreader.Object, error) {
	return manifestreader.Object{}, manifestreader.ErrNotFound
}

// heldStore answers every request with ErrNotFound, and holds the ones after the first until the test releases
// them.
type heldStore struct {
	manifestreader.NoLifecycle

	entered chan struct{}
	release chan struct{}
	gets    atomic.Int64
}

func newHeldStore() *heldStore {
	return &heldStore{entered: make(chan struct{}, 4), release: make(chan struct{})}
}

func (s *heldStore) Get(context.Context, manifestreader.GetRequest) (manifestreader.Object, error) {
	if s.gets.Add(1) > 1 {
		s.entered <- struct{}{}

		<-s.release
	}

	return manifestreader.Object{}, manifestreader.ErrNotFound
}

// TestReader_Refresh_SharedRound: calls that arrive while a refresh round runs are served by the next round, and
// share it: the round that runs read the manifest before they arrived. The first call, the second round and the
// third one are three rounds in all, and no round runs after them because of a signal that was left: a fourth
// call is served by the fourth round and by nothing else.
func TestReader_Refresh_SharedRound(t *testing.T) {
	t.Parallel()

	const callers = 3

	store := newHeldStore()
	rdr := launchRig(t, store, &manifestreader.Config{DisableJitter: true})
	rdr.settle()

	results := make(chan manifestreader.RefreshResult, callers+1)

	var wg sync.WaitGroup

	refresh := func() {
		result, err := rdr.reader.Refresh(t.Context())
		assert.NoError(t, err)

		results <- result
	}

	wg.Go(refresh)
	<-store.entered

	assert.Equal(t, 0, rdr.reader.RefreshWaiting(), "the round that runs is not waiting")

	for range callers {
		wg.Go(refresh)
	}

	require.Eventually(t, func() bool { return rdr.reader.RefreshWaiting() == callers }, wait, time.Millisecond,
		"the callers joined the next round")

	close(store.release)
	wg.Wait()
	close(results)

	for result := range results {
		assert.Equal(t, manifestreader.PollNotFound, result.Poll.Result)
		assert.Equal(t, manifestreader.ReasonMissing, result.Poll.Reason)
		assert.False(t, result.Changed)
		assert.Equal(t, uint64(0), result.Generation)
	}

	assert.Equal(t, int64(3), store.gets.Load(), "the first round, the one that runs, and one shared round after it")
	assert.Equal(t, 0, rdr.reader.RefreshWaiting(), "nobody waits")

	_, err := rdr.reader.Refresh(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int64(4), store.gets.Load(), "a call is served by one round, and no signal started another")
}

// TestReader_Refresh_NotPolling: a refresh before Run and after it ended is refused.
func TestReader_Refresh_NotPolling(t *testing.T) {
	t.Parallel()

	reader, err := manifestreader.New(notFoundStore{},
		&manifestreader.Config{ManifestKey: "m", Connection: "c", DisableJitter: true})
	require.NoError(t, err)

	_, err = reader.Refresh(t.Context())
	require.ErrorIs(t, err, manifestreader.ErrNotPolling, "before Run")

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- reader.Run(ctx) }()

	cancel()
	require.NoError(t, <-done)

	_, err = reader.Refresh(t.Context())
	require.ErrorIs(t, err, manifestreader.ErrNotPolling, "after Run")
}

// TestReader_Refresh_ContextEnds: a refresh whose context ends stops waiting, and the round it waited for still
// ends on its own.
func TestReader_Refresh_ContextEnds(t *testing.T) {
	t.Parallel()

	store := newHeldStore()
	rdr := launchRig(t, store, &manifestreader.Config{DisableJitter: true})
	rdr.settle()

	ctx, cancel := context.WithCancel(t.Context())
	errs := make(chan error, 1)

	go func() {
		_, err := rdr.reader.Refresh(ctx)
		errs <- err
	}()

	<-store.entered
	cancel()
	require.ErrorIs(t, <-errs, context.Canceled)

	close(store.release)
}
