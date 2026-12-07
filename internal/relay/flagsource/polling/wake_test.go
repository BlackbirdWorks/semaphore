package polling_test

import (
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// runWakeStore runs the source on a store with four flag files and some readers, the interval of an hour and the pass
// timeout of 100 s; the first flag file hangs until its read is cancelled (the store honours the cancellation).
func runWakeStore(t *testing.T, hungFiles, readers int) (*hangRun, []string) {
	t.Helper()

	store, names := bigStore(4)

	for _, name := range names[:hungFiles] {
		store.hang("flags/"+name+".yaml", hangHonour, "")
	}

	src, err := polling.New(&polling.Config{
		Backends:      map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
		Sources:       []polling.SourceSpec{sourceSpec()},
		Concurrency:   readers,
		DisableJitter: true,
		PollInterval:  time.Hour,
		PassTimeout:   100 * time.Second,
		Logger:        slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	return newRun(src), names
}

// One reader is held by a hung read, so the other files are not started. The hung read ends with an error when the pass
// timeout cancels it: the freed reader wakes the lane, and the files that were not started are read at once, not an
// hour later at the next tick.
func TestSource_Run_AReadThatEndsWithAnErrorWakesTheFilesNotStarted(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		run, names := runWakeStore(t, 1, 1)

		time.Sleep(99 * time.Second)
		synctest.Wait()
		assert.Zero(t, countSets(run.drain()), "the hung read still holds the reader: no file is served")

		time.Sleep(40 * time.Second)
		synctest.Wait()

		last := setOf(run.drain(), "x.yaml")
		require.NotNil(t, last)
		assert.Equal(t, flagsource.KindSet, last.Kind)
		assert.Len(t, filesOf(last), len(names)-1, "the three healthy files are served when the reader is free")
		assert.Less(t, time.Since(begin), time.Hour)

		run.stop(t)
	})
}

// A store that hangs on every file does not make the lane spin: a pass is started only by a freed reader, and the
// readers are freed once in a pass timeout. Ten minutes of fake time: the first pass, then one wake for each round of
// cancelled reads (the pass timeout of 100 s).
func TestSource_Run_AHungStoreDoesNotSpinPasses(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		run, _ := runWakeStore(t, 4, 1)

		time.Sleep(10 * time.Minute)
		synctest.Wait()

		assert.EqualValues(t, 6, run.src.Stats().Passes, "one pass for each freed reader, none in between")

		run.stop(t)
	})
}

// A read that the pass stopped waiting for ends with an error while every file was started: no reader is wanted by a
// file that waits, and the answer is no good one, so the lane has nothing to read and is not woken. The next pass is
// the one of the interval (an hour), not one at the end of the read.
func TestSource_Run_AnAbandonedReadThatEndsWithAnErrorWakesNothingWhenEveryFileWasStarted(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		run, names := runWakeStore(t, 1, 4)

		// the hung read is abandoned at the bound (30 s) and cancelled at the pass timeout (100 s)
		time.Sleep(10 * time.Minute)
		synctest.Wait()

		last := setOf(run.drain(), "x.yaml")
		require.NotNil(t, last)
		assert.Len(t, filesOf(last), len(names)-1, "the healthy files are served, the hung one is not")
		assert.EqualValues(t, 1, run.src.Stats().Passes, "the end of the hung read starts no pass")

		run.stop(t)
	})
}

// countSets counts the events that serve a flag set.
func countSets(events []flagsource.Event) int {
	count := 0

	for i := range events {
		if events[i].Kind == flagsource.KindSet {
			count++
		}
	}

	return count
}

// A flag file is removed from the store while its slow read runs, and the read answers after that. The listing says the
// file does not exist, so its answer is not served: the file is not brought back by a read that began before it was
// removed. When the file is created again, with other content, that content is read fresh and served.
func TestSource_Run_ALateAnswerForAnObjectTheListingNowLacksIsNotServed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		run := runHangWith(t, store, time.Time{}, fastPoll, 2)

		time.Sleep(fastBound + time.Second)
		synctest.Wait()
		require.NotNil(t, setOf(run.drain(), "ab.yaml"))

		store.hang(fileB, hangSlow, "")
		store.delays[fileB] = slowRead
		store.put(fileB, flagFile(20))

		for store.getsOf(fileB) < 2 {
			time.Sleep(time.Second)
			synctest.Wait()
		}

		store.remove(fileB)
		run.drain()

		time.Sleep(slowRead + 3*fastPoll)
		synctest.Wait()

		for _, event := range run.drain() {
			assert.NotContains(t, filesOf(&event), fileB, "the answer of the read that began before the removal")
		}

		store.hang(fileB, 0, "")
		store.put(fileB, flagFile(30))

		// a file that was missing is asked for again after a growing number of passes (at most maxMissSkip)
		time.Sleep(40 * fastPoll)
		synctest.Wait()

		back := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, back)
		assert.Equal(t, "30", versionOf(back, fileB), "the new content, read fresh")

		run.stop(t)
	})
}
