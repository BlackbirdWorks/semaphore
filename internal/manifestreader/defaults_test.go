package manifestreader_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// signalStore answers every request with ErrNotFound, and tells the test about the first one.
type signalStore struct {
	manifestreader.NoLifecycle

	asked chan struct{}
}

func (s signalStore) Get(context.Context, manifestreader.GetRequest) (manifestreader.Object, error) {
	select {
	case s.asked <- struct{}{}:
	default:
	}

	return manifestreader.Object{}, manifestreader.ErrNotFound
}

// TestNew_DefaultJitterSpreadsThePolls: a reader that is given no jitter source draws from the real one. After the
// start phase every wait is within the interval spread by the fraction, the waits are not all equal, and they use
// the whole range.
func TestNew_DefaultJitterSpreadsThePolls(t *testing.T) {
	t.Parallel()

	const (
		rounds   = 400
		interval = 100 * time.Second
		fraction = 0.1
		lowest   = 90 * time.Second
		highest  = 110 * time.Second
	)

	sched := newFakeSched()
	store := newFakeStore()
	publish(t, store, 1, threeObjects()...)

	cfg := &manifestreader.Config{
		ManifestKey: manifestKey, Connection: connControl, Channel: testChannel, PollInterval: interval,
		JitterFraction: fraction,
	}

	reader, err := manifestreader.New(store, cfg, manifestreader.WithScheduler(sched))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()

	done := make(chan error, 1)

	go func() { done <- reader.Run(ctx) }()

	for range rounds + 1 {
		select {
		case <-sched.entered:
		case <-ctx.Done():
			require.FailNow(t, "the reader did not reach its wait")
		}

		sched.release <- struct{}{}
	}

	cancel()
	require.NoError(t, <-done)

	var (
		sum     time.Duration
		buckets [4]int
		seen    = map[int64]struct{}{}
	)

	waits := sched.waited()
	require.GreaterOrEqual(t, len(waits), rounds+1)

	// the first wait is the random start phase, within [0, 5 s]
	assert.LessOrEqual(t, waits[0], 5*time.Second)

	for _, got := range waits[1 : rounds+1] {
		require.GreaterOrEqual(t, got, lowest)
		require.LessOrEqual(t, got, highest)

		sum += got
		seen[int64(got)] = struct{}{}
		buckets[min(int((got-lowest)*4/(highest-lowest)), 3)]++
	}

	assert.Greater(t, len(seen), rounds/2, "the waits are not constant")
	assert.InDelta(t, float64(interval), float64(sum)/rounds, float64(interval)*0.02, "the mean is the interval")

	for i, count := range buckets {
		assert.Greater(t, count, rounds/8, "quarter %d of the range is used", i)
	}
}

// TestNew_DefaultSchedulerStopsWithTheContext: the reader that New builds without a scheduler waits for the poll
// interval with the timer of the process, and Run still returns when its context ends. A wait that ignored the
// context would keep Run for the interval, and the bound of the test would fail it.
func TestNew_DefaultSchedulerStopsWithTheContext(t *testing.T) {
	t.Parallel()

	store := signalStore{asked: make(chan struct{}, 1)}

	reader, err := manifestreader.New(store, &manifestreader.Config{
		ManifestKey: "m", Connection: "c", PollInterval: time.Hour, DisableJitter: true,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)

	go func() { done <- reader.Run(ctx) }()

	bound, stop := context.WithTimeout(t.Context(), wait)
	defer stop()

	select {
	case <-store.asked:
	case <-bound.Done():
		require.FailNow(t, "the reader did not ask the store")
	}

	// the round ends when the status counts its poll: the reader waits for the next one from then on
	require.Eventually(t, func() bool { return reader.Status().Polls == 1 }, wait, time.Millisecond)

	cancel()

	select {
	case runErr := <-done:
		require.NoError(t, runErr)
	case <-bound.Done():
		require.FailNow(t, "Run did not stop with its context: the wait ignores it")
	}

	assert.Equal(t, uint64(1), reader.Status().Polls)
}
