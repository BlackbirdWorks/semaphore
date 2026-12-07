package polling_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// setOfFiles is a flag set file that names the flag files.
func setOfFiles(apiKey string, names ...string) string {
	var set strings.Builder

	set.WriteString("apiKeys: [" + apiKey + "]\nflags:\n")

	for _, name := range names {
		set.WriteString("  - {key: flags/" + name + ".yaml}\n")
	}

	return set.String()
}

// unreadableSets are the sets that an event said unusable.
func unreadableSets(events []flagsource.Event) []string {
	var out []string

	for i := range events {
		if events[i].Kind == flagsource.KindUnreadable {
			out = append(out, events[i].Set.Key)
		}
	}

	return out
}

// Cold start, one reader: three files of one flag set hang and four fast ones follow. The fast files are read with the
// same wait as every file, so both flag sets are served in the first pass: the flag set that has only fast files is
// never
// reported unusable, and the other one has its four fast files and three failed ones.
func TestSource_Run_ColdStartHealthyFilesAreServedInThePassThatReadsThem(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		files := map[string]string{
			setsPrefix + "x.yaml": setOfFiles("key-x", "s0", "s1", "s2", "g0", "g1", "g2", "g3"),
			setsPrefix + "y.yaml": setOfFiles("key-y", "g0", "g1", "g2", "g3"),
		}

		for _, name := range []string{"s0", "s1", "s2", "g0", "g1", "g2", "g3"} {
			files["flags/"+name+".yaml"] = flagFile(1)
		}

		store := newHangStore(files)

		for _, name := range []string{"s0", "s1", "s2"} {
			store.hang("flags/"+name+".yaml", hangIgnore, flagFile(1))
		}

		begin := time.Now()
		run := runHangWith(t, store, begin.Add(startBound), hangPoll, 1)

		time.Sleep(3 * wantStartBound)
		synctest.Wait()

		assert.Equal(t, begin.Add(3*wantStartBound), time.Now())

		events := run.drain()
		assert.Empty(t, unreadableSets(events), "no flag set is reported unusable")

		setX, setY := setOf(events, "x.yaml"), setOf(events, "y.yaml")
		require.NotNil(t, setX)
		require.NotNil(t, setY)
		assert.Len(t, filesOf(setX), 4)
		assert.Len(t, setX.Failed, 3)

		for _, failed := range setX.Failed {
			assert.Equal(t, flagsource.ReasonTimeout, failed.Reason)
		}

		assert.Len(t, filesOf(setY), 4)
		assert.Empty(t, setY.Failed)

		close(store.release)
		run.stop(t)
	})
}

// A hundred files, four readers, the first three hang: a connection never has more than twice as many reads running as
// the source has readers (the ones the pass waits for and the ones past their bound), whatever the answer of the store.
func TestSource_Run_HungReadsNeverPileUpOnAConnection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const readers, total = 4, 100

		names := make([]string, 0, total)
		files := map[string]string{}

		for i := range total {
			name := fmt.Sprintf("f%03d", i)
			names = append(names, name)
			files["flags/"+name+".yaml"] = flagFile(1)
		}

		files[setsPrefix+"x.yaml"] = setOfFiles("key-x", names...)
		store := newHangStore(files)

		for _, name := range names[:3] {
			store.hang("flags/"+name+".yaml", hangIgnore, flagFile(1))
		}

		run := runHangWith(t, store, time.Time{}, fastPoll, readers)

		time.Sleep(3 * fastBound)
		synctest.Wait()

		last := setOf(run.drain(), "x.yaml")
		require.NotNil(t, last)
		assert.Len(t, filesOf(last), total-3, "every healthy file is served")
		assert.LessOrEqual(t, store.mostReadsAtOnce(), 2*readers)

		close(store.release)
		run.stop(t)
	})
}

// One reader (the slow set holds three reads at least): three reads hang past their bound, the fourth is cut at its
// bound, and nothing else of that connection is started in the pass. Another connection is served in the same pass.
func TestSource_Run_AConnectionWithItsSlowReadsAtTheCapIsCutForThePass(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const other = "other"

		mainFiles := map[string]string{
			setsPrefix + "a.yaml": setOfFiles("key-a", "h0", "h1", "h2", "h3", "g0", "g1"),
			"flags/g0.yaml":       flagFile(1),
			"flags/g1.yaml":       flagFile(1),
		}
		store := newHangStore(mainFiles)

		for _, name := range []string{"h0", "h1", "h2"} {
			store.put("flags/"+name+".yaml", flagFile(1))
			store.hang("flags/"+name+".yaml", hangIgnore, flagFile(1))
		}

		store.put("flags/h3.yaml", flagFile(1))
		store.hang("flags/h3.yaml", hangHonour, "")

		otherStore := newMemStore(map[string]string{
			"o/b.yaml":      setOfFiles("key-b", "o1", "o2", "o3"),
			"flags/o1.yaml": flagFile(2), "flags/o2.yaml": flagFile(2), "flags/o3.yaml": flagFile(2),
		})

		src, err := polling.New(&polling.Config{
			Backends: map[string]polling.Backend{
				connSrc: {Store: store, Lister: store},
				other:   {Store: otherStore, Lister: otherStore},
			},
			Sources: []polling.SourceSpec{
				sourceSpec(), {Connection: other, Prefix: "o/"},
			},
			Concurrency: 1, DisableJitter: true, PollInterval: fastPoll,
			Logger: slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)

		run := newRun(src)
		begin := time.Now()

		time.Sleep(4*fastBound + time.Second)
		synctest.Wait()

		events := run.drain()

		var mainSet, otherSet *flagsource.Event

		for i := range events {
			switch events[i].Set.Key {
			case setsPrefix + "a.yaml":
				mainSet = &events[i]
			case "o/b.yaml":
				otherSet = &events[i]
			}
		}

		require.NotNil(t, mainSet)
		require.NotNil(t, otherSet)
		assert.Equal(
			t,
			flagsource.KindUnreadable,
			mainSet.Kind,
			"the dead connection: nothing of the flag set was read",
		)
		assert.Equal(t, flagsource.ReasonTimeout, mainSet.Reason)

		assert.Zero(t, store.getsOf("flags/g0.yaml"), "no read of the connection starts after the cut")
		assert.Zero(t, store.getsOf("flags/g1.yaml"))
		assert.Zero(t, store.runningOf("flags/h3.yaml"), "the read over the cap was cancelled")
		assert.Len(t, filesOf(otherSet), 3, "the other connection is served in the same pass")
		assert.Equal(t, begin.Add(4*fastBound+time.Second), time.Now())

		// the next passes (the dead connection stays dead): the objects that were not read go first, and the connection
		// is cut again at the first of them, so the healthy files of the connection are still not requested
		time.Sleep(3 * fastPoll)
		synctest.Wait()

		assert.Zero(t, store.getsOf("flags/g0.yaml"))
		assert.Greater(t, store.getsOf("flags/h3.yaml"), 1, "the object that was cut is the first one read again")

		close(store.release)
		run.stop(t)
	})
}

// Twenty files whose reads are slow, eight readers: no pass holds more than the slow cap of reads, and the files that
// were not read in a pass (not started, or cut) are read first in the next one, so every file is served after a few
// passes. At 45 s the reads end before the next ones reach their bound; at 100 s the slow set is full, reads are cut
// and the rest of the pass is not started.
func TestSource_Run_SlowButHealthyStoreServesEveryObjectOverPasses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		delay      time.Duration
		wantWithin time.Duration
		// wantMost is the most reads at once: readers plus the slow cap. The store of both rows ignores the cancellation,
		// so a read that was cut runs on to its end and still counts against the connection.
		wantMost int
	}{
		{name: "45 s reads", delay: slowRead, wantWithin: 4 * time.Minute, wantMost: 16},
		{name: "100 s reads, store ignores the cancellation", delay: 100 * time.Second, wantWithin: 8 * time.Minute,
			wantMost: 16},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				const count = 20

				names := make([]string, 0, count)
				files := map[string]string{}

				for i := range count {
					name := fmt.Sprintf("f%02d", i)
					names = append(names, name)
					files["flags/"+name+".yaml"] = flagFile(1)
				}

				files[setsPrefix+"x.yaml"] = setOfFiles("key-x", names...)
				store := newHangStore(files)

				for _, name := range names {
					key := "flags/" + name + ".yaml"
					store.modes[key], store.delays[key] = hangSlow, tt.delay
				}

				begin := time.Now()
				run := runHangWith(t, store, time.Time{}, wantReadBound, 8)

				var served time.Duration

				for range 100 {
					time.Sleep(10 * time.Second)
					synctest.Wait()

					if last := setOf(run.drain(), "x.yaml"); last != nil && len(filesOf(last)) == count {
						served = time.Since(begin)

						break
					}
				}

				assert.Positive(t, served, "every object is served")
				assert.LessOrEqual(t, served, tt.wantWithin)
				assert.LessOrEqual(t, store.mostReadsAtOnce(), tt.wantMost)
				t.Logf("all %d objects served after %s", count, served)

				run.stop(t)
			})
		})
	}
}

// A file leaves its flag set file while its slow read runs, and the read answers after that. No pass asks for the file,
// so the answer waits; after a few passes it is dropped. When the file comes back later, with other content, the
// flag set is served with what the store holds then, never with the old answer.
func TestSource_Run_ALateAnswerNobodyAskedForIsDroppedAfterAFewPasses(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const setKey = setsPrefix + "x.yaml"

		store := newHangStore(map[string]string{setKey: setBoth, fileA: flagFile(1), fileB: flagFile(1)})
		store.slow(slowRead)

		run := runHangWith(t, store, time.Time{}, fastPoll, 2)

		time.Sleep(fastBound + time.Second)
		synctest.Wait()
		run.drain()

		// b leaves the flag set file while its read (45 s) runs; the read answers at 45 s
		store.put(setKey, "apiKeys: [key-ab]\nflags:\n  - {key: flags/a.yaml}\n")

		time.Sleep(slowRead + 6*fastPoll)
		synctest.Wait()
		run.drain()

		require.Zero(t, run.src.Stats().SlowReads, "the read ended")

		// b is back, changed, and the store reads it fast
		store.hang(fileB, 0, "")
		store.put(fileB, flagFile(2))
		store.put(setKey, setBoth)

		time.Sleep(2 * fastPoll)
		synctest.Wait()

		seen := 0

		for _, event := range run.drain() {
			if event.Set.Key == setKey && event.Kind == flagsource.KindSet {
				seen++

				assert.Equal(
					t,
					flagFile(2),
					filesOf(&event)[fileB],
					"never the answer of the read that ended long before",
				)
			}
		}

		assert.Positive(t, seen, "the flag set was served with b")

		run.stop(t)
	})
}

// closableStore counts the reads that begin after its Close.
type closableStore struct {
	*hangStore

	closed    atomic.Bool
	usedAfter atomic.Int64
}

func (c *closableStore) Close(context.Context) error {
	c.closed.Store(true)

	return nil
}

func (c *closableStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if c.closed.Load() {
		c.usedAfter.Add(1)
	}

	return c.hangStore.Get(ctx, req)
}

// A read that outlives the shutdown (a store that ignores the cancellation) ends after its owner closed the store: it
// makes no further request (the second read of a store that is read twice) on the closed store.
func TestSource_Run_ASlowReadThatOutlivesTheShutdownNeverUsesTheClosedStore(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hang := newHangStore(map[string]string{
			setsPrefix + "x.yaml": setOfFiles("key-x", "a", "b"), fileA: flagFile(1), fileB: flagFile(1),
		})
		hang.hang(fileB, hangIgnore, flagFile(1))

		store := &closableStore{hangStore: hang}

		src, err := polling.New(&polling.Config{
			Backends:    map[string]polling.Backend{connSrc: {Store: store, Lister: hang, ReadTwice: true}},
			Sources:     []polling.SourceSpec{sourceSpec()},
			Concurrency: 2, DisableJitter: true, PollInterval: fastPoll, Logger: slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)

		run := newRun(src)

		time.Sleep(fastBound + time.Second)
		synctest.Wait()
		require.Equal(t, 1, src.Stats().SlowReads)

		run.stop(t)
		require.NoError(t, store.Close(t.Context()))

		close(hang.release)
		synctest.Wait()

		assert.Zero(t, store.usedAfter.Load(), "no request is made on the closed store")
	})
}

// Five files, one reader (the connection runs at most four reads), every read takes 100 s, the interval is 10 s and
// every file changes once, at 30 s: the first reads run past their bound, the fourth is cut and the fifth is not
// started. When the first slot frees (100 s), the next pass reads the file that was not read before the files that
// were served and changed since: no file stays stale for ever behind the ones read first.
func TestSource_Run_UnreadFilesAreReadBeforeTheServedOnesInTheNextPass(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const count = 5

		names := make([]string, 0, count)
		files := map[string]string{}

		for i := range count {
			name := fmt.Sprintf("f%d", i)
			names = append(names, name)
			files["flags/"+name+".yaml"] = flagFile(1)
		}

		files[setsPrefix+"x.yaml"] = setOfFiles("key-x", names...)
		store := newHangStore(files)

		for _, name := range names {
			key := "flags/" + name + ".yaml"
			store.modes[key], store.delays[key] = hangSlow, 100*time.Second
		}

		begin := time.Now()
		run := runHangWith(t, store, time.Time{}, fastPoll, 1)

		var served time.Duration

		for round := range 1200 {
			time.Sleep(time.Second)
			synctest.Wait()

			if round == 30 {
				for _, name := range names {
					store.put("flags/"+name+".yaml", flagFile(2+round))
				}
			}

			if last := setOf(run.drain(), "x.yaml"); last != nil && len(filesOf(last)) == count {
				served = time.Since(begin)

				break
			}
		}

		// the first pass reads the set file and the first four files (the fifth is blocked); the next read is the fifth
		order := store.readOrder()
		require.GreaterOrEqual(t, len(order), 6)

		wantOrder := []string{
			setsPrefix + "x.yaml", "flags/f0.yaml", "flags/f1.yaml", "flags/f2.yaml", "flags/f3.yaml", "flags/f4.yaml",
		}
		assert.Equal(t, wantOrder, order[:6], "the file that was not read goes before the changed ones")

		assert.Positive(t, served, "every file is served")
		// the instant of the late answers against the passes is the scheduler's: 5 min 30 s to 9 min 10 s in 30 runs
		assert.LessOrEqual(t, served, 15*time.Minute)
		assert.LessOrEqual(t, store.mostReadsAtOnce(), 4)
		t.Logf("all %d files served after %s", count, served)

		run.stop(t)
	})
}
