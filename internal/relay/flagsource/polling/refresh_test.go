package polling_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// What a Refresh answers: the result of the pass that answers it, and an error when the source stops before that pass.

// refreshAfter is a time that lets every lane run its next scheduled pass, the backoff of a failed one included.
const refreshAfter = time.Hour

func refreshAsync(ctx context.Context, src *polling.Source) <-chan error {
	done := make(chan error, 1)

	go func() { done <- src.Refresh(ctx) }()

	return done
}

// A Refresh that waits for a pass that will not start, because Run stopped, returns at once with ErrStopped: it does
// not wait for its own context.
func TestSource_Refresh_ReturnsWhenRunStops(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rig, storeA, _ := twoSources(t)

		// a pass of the place is in flight and held: the pass that answers the call starts after it
		storeA.hangOn("list")
		require.True(t, rig.src.Nudge())
		awaitEntered(t, storeA)

		done := refreshAsync(t.Context(), rig.src)

		synctest.Wait()
		rig.cancel()
		synctest.Wait()

		select {
		case got := <-done:
			require.ErrorIs(t, got, polling.ErrStopped)
		default:
			require.FailNow(t, "the Refresh waits after Run stopped")
		}
	})
}

// A Refresh made before Run, which sees the lanes of Run and waits for their first pass, returns with ErrStopped when
// Run stops first; it never answers with nil.
func TestSource_Refresh_BeforeRunReturnsWhenRunStops(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
		src, err := polling.New(&polling.Config{
			Backends: map[string]polling.Backend{"a": {Store: store, Lister: store}},
			Sources:  []polling.SourceSpec{{Connection: "a", Prefix: setsPrefix}}, Concurrency: 2, DisableJitter: true,
		})
		require.NoError(t, err)

		done := refreshAsync(t.Context(), src)

		synctest.Wait()
		store.hangOn("list")

		ctx, cancel := context.WithCancel(t.Context())
		run := make(chan error, 1)

		go func() { run <- src.Run(ctx, make(chan flagsource.Event, 64)) }()

		awaitEntered(t, store)
		cancel()
		synctest.Wait()

		require.NoError(t, <-run)

		select {
		case got := <-done:
			require.ErrorIs(t, got, polling.ErrStopped)
		default:
			require.FailNow(t, "the Refresh waits after Run stopped")
		}
	})
}

// A Refresh returns the result of the pass that answers it. The place that comes second in its order is read after the
// first one answered: a pass of it that failed and was followed by one that worked still fails the call, and a pass
// that worked and was followed by one that failed does not.
func TestSource_Refresh_ReturnsTheResultOfThePassThatAnswers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// failFirst makes the answering pass of the second place fail and its next one work; otherwise the answering pass
		// works and the next one fails.
		failFirst bool
	}{
		{name: "an error that clears between passes", failFirst: true},
		{name: "an error that appears between passes", failFirst: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				rig, storeA, storeB := twoSources(t)

				setList := func(fail bool) {
					storeB.mu.Lock()
					storeB.failList, storeB.failErr = fail, errDown
					storeB.mu.Unlock()
				}

				setList(tt.failFirst)
				storeA.hangOn("list")

				done := refreshAsync(t.Context(), rig.src)

				// the answering pass of the first place is held; the second place has ended its own
				awaitEntered(t, storeA)
				synctest.Wait()

				setList(!tt.failFirst)
				time.Sleep(refreshAfter)
				synctest.Wait()

				storeA.open()
				synctest.Wait()

				var err error

				select {
				case err = <-done:
				default:
					require.FailNow(t, "the Refresh did not return")
				}

				if tt.failFirst {
					require.ErrorIs(t, err, polling.ErrPass)
				} else {
					require.NoError(t, err)
				}

				rig.stop(t)
			})
		})
	}
}

// The error of Stats is the one of a place whose last pass failed: a place that works clears its own error only, and
// the error of another place stays until that place works.
func TestSource_Stats_LastErrorIsClearedByItsOwnPlace(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rig, storeA, _ := twoSources(t)

		setList := func(fail bool) {
			storeA.mu.Lock()
			storeA.failList, storeA.failErr = fail, errDown
			storeA.mu.Unlock()
		}

		setList(true)
		time.Sleep(refreshAfter)
		synctest.Wait()

		stats := rig.src.Stats()
		assert.NotEmpty(t, stats.LastError, "the place that cannot be listed")
		assert.False(t, stats.LastErrorAt.IsZero())

		// the other place works again and again: it does not clear the error of the first
		time.Sleep(refreshAfter)
		synctest.Wait()
		assert.NotEmpty(t, rig.src.Stats().LastError)

		setList(false)
		time.Sleep(refreshAfter)
		synctest.Wait()

		stats = rig.src.Stats()
		assert.Empty(t, stats.LastError)
		assert.True(t, stats.LastErrorAt.IsZero())

		rig.stop(t)
	})
}

// cancelOnArmedPass receives the events of the source, and cancels when the end of a pass arrives while armed.
func cancelOnArmedPass(
	out <-chan flagsource.Event, finished <-chan struct{}, armed *atomic.Bool, cancel context.CancelFunc,
) {
	for {
		select {
		case event := <-out:
			if event.Kind == flagsource.KindPass && armed.Load() {
				cancel()
			}
		case <-finished:
			return
		}
	}
}

// A Refresh whose pass completed and delivered returns that pass's result, also when Run stops at the same moment: the
// consumer stops Run when it receives the end of the pass that answers the call, so the end of the pass and the stop
// meet. It is a race by nature (which of the two a waiting Refresh sees first is up to the scheduler), so the test
// repeats it: the answer is nil every time.
func TestSource_Refresh_AnswersWithTheCompletedPassWhenRunStopsAtOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		for range 200 {
			store := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			src, err := polling.New(&polling.Config{
				Backends:    map[string]polling.Backend{"a": {Store: store, Lister: store}},
				Sources:     []polling.SourceSpec{{Connection: "a", Prefix: setsPrefix}},
				Concurrency: 2, DisableJitter: true,
			})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			out := make(chan flagsource.Event)
			done := make(chan error, 1)
			finished := make(chan struct{})

			var armed atomic.Bool

			go func() { done <- src.Run(ctx, out) }()

			go cancelOnArmedPass(out, finished, &armed, cancel)

			// the first pass has ended and been received
			synctest.Wait()
			armed.Store(true)

			answer := refreshAsync(t.Context(), src)

			synctest.Wait()

			select {
			case err = <-answer:
				require.NoError(t, err, "the pass that answers the call completed and delivered")
			default:
				require.FailNow(t, "the Refresh did not return")
			}

			require.NoError(t, <-done)
			close(finished)
			cancel()
			synctest.Wait()
		}
	})
}

// A Refresh that waits for a pass whose read does not stop for its context returns when Run is told to stop: it does
// not wait for the read, which holds the lane (and Run) until it answers.
func TestSource_Refresh_ReturnsWhileAReadThatIgnoresItsContextHangs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
		rig := startLanes(t, map[string]*gatedStore{"a": store},
			[]polling.SourceSpec{{Connection: "a", Prefix: setsPrefix}})
		rig.awaitSet(t, flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}, 1)
		synctest.Wait()

		// the next read of the flag file hangs, and ignores the end of its context
		store.slowReadBlind(flagFile(2))
		store.put(fileA, flagFile(2))
		require.True(t, rig.src.Nudge())
		awaitEntered(t, store)

		answer := refreshAsync(t.Context(), rig.src)

		synctest.Wait()
		rig.cancel()
		<-store.sawCancel
		synctest.Wait()

		select {
		case got := <-answer:
			require.ErrorIs(t, got, polling.ErrStopped)
		default:
			require.FailNow(t, "the Refresh waits for the read that hangs")
		}

		store.release()
		rig.stop(t)
	})
}
