package polling_test

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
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

	_, _ = set.WriteString("apiKeys: [" + apiKey + "]\nflags:\n")

	for _, name := range names {
		_, _ = set.WriteString("  - {key: flags/" + name + ".yaml}\n")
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

// bigStore is a store with one flag set file x that names count flag files f00, f01, ...; the names are returned.
func bigStore(count int) (*hangStore, []string) {
	names := make([]string, 0, count)
	files := map[string]string{}

	for i := range count {
		name := fmt.Sprintf("f%02d", i)
		names = append(names, name)
		files["flags/"+name+".yaml"] = flagFile(1)
	}

	files[setsPrefix+"x.yaml"] = setOfFiles("key-x", names...)

	return newHangStore(files), names
}

// servedAt steps the fake clock by step until the newest event of the flag set x holds count files, each at the
// version want (every file when want is empty); it returns the time since begin, zero when limit passed first.
func servedAt(run *hangRun, begin time.Time, count int, want string, step, limit time.Duration) time.Duration {
	for time.Since(begin) < limit {
		time.Sleep(step)
		synctest.Wait()

		last := setOf(run.drain(), "x.yaml")
		if last == nil || len(filesOf(last)) != count {
			continue
		}

		done := true

		for key := range filesOf(last) {
			done = done && (want == "" || versionOf(last, key) == want)
		}

		if done {
			return time.Since(begin)
		}
	}

	return 0
}

// Cold start is main's (nothing is served yet): the wait for the files is the time left to the start deadline. A store
// whose reads take 30 s serves the flag set at 30 s with its flags, and no unusable flag set is sent before; a dead
// connection (every request hangs until its deadline) sends its answer at the start deadline, as main does, with the
// reason timeout for its flag set, and the status names the connection as one that cannot be read.
func TestSource_Run_ColdStartWaitsForTheStartDeadlineAsMainDoes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantReason flagsource.Reason
		wantErr    string
		wantAt     time.Duration
		wantKind   flagsource.Kind
		dead       bool
	}{
		{name: "a slow healthy store", wantAt: 30 * time.Second, wantKind: flagsource.KindSet},
		{name: "a dead connection", dead: true, wantAt: startBound, wantKind: flagsource.KindUnreadable,
			wantReason: flagsource.ReasonTimeout, wantErr: "cannot read the connection"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				store := newHangStore(hangFiles())

				if tt.dead {
					for _, key := range []string{setsPrefix + "ab.yaml", setsPrefix + "c.yaml", fileA, fileB, fileC} {
						store.hang(key, hangHonour, "")
					}
				} else {
					store.slow(tt.wantAt)
					store.hang(fileB, hangSlow, "")
					store.delays[fileB] = tt.wantAt
				}

				run := runHang(t, store, begin.Add(startBound))

				time.Sleep(tt.wantAt - time.Nanosecond)
				synctest.Wait()
				assert.Empty(t, run.drain(), "nothing is sent before")

				time.Sleep(time.Nanosecond)
				synctest.Wait()

				events := run.drain()
				set := setOf(events, "ab.yaml")
				require.NotNil(t, set)
				assert.Equal(t, tt.wantKind, set.Kind)
				assert.Equal(t, tt.wantReason, set.Reason)

				if !tt.dead {
					assert.Equal(t, map[string]string{fileA: flagFile(1), fileB: flagFile(2)}, filesOf(set))
				}

				if tt.wantErr == "" {
					assert.Empty(t, run.src.Stats().LastError)
				} else {
					assert.Contains(t, run.src.Stats().LastError, tt.wantErr)
				}

				run.stop(t)
			})
		})
	}
}

// One reader per request never goes beyond the readers of the source: a hundred files, four readers, the first three
// hang for good. A read holds its reader until it ends, so at most four requests run at once, never more.
func TestSource_Run_ReadsNeverExceedTheReadersOfTheSource(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const readers, total = 4, 100

		store, names := bigStore(total)

		for _, name := range names[:3] {
			store.hang("flags/"+name+".yaml", hangIgnore, flagFile(1))
		}

		run := runHangWith(t, store, time.Time{}, fastPoll, readers)

		time.Sleep(3 * fastBound)
		synctest.Wait()

		last := setOf(run.drain(), "x.yaml")
		require.NotNil(t, last)
		assert.Len(t, filesOf(last), total-3, "every healthy file is served")
		assert.Equal(t, readers, store.mostReadsAtOnce())

		close(store.release)
		run.stop(t)
	})
}

// Forty files, eight readers, a healthy store whose reads are slow, poll interval 10 s: every file is served, never
// more than eight requests run, never two reads of a file, and the last file is served at the time main needs:
// 40 x 97 s / 8 = 485 s, 40 x 45 s / 8 = 225 s (a wave of reads that ends on the grid of the passes would make the
// instant depend on the order of two timers of one instant: the 97 s reads do not). With every file changed at 30 s
// the new value reaches every file after 582 s: the reads that began before the change carry the old value and are
// read again.
func TestSource_Run_SlowButHealthyStoreServesEveryObjectAtMainsSpeed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		delay      time.Duration
		changeAt   time.Duration
		wantServed time.Duration
	}{
		{name: "97 s reads", delay: 97 * time.Second, wantServed: 485 * time.Second},
		{name: "45 s reads", delay: 45 * time.Second, wantServed: 225 * time.Second},
		{name: "97 s reads, every file changes at 30 s", delay: 97 * time.Second, changeAt: 30 * time.Second,
			wantServed: 582 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				const count = 40

				store, names := bigStore(count)

				for _, name := range names {
					key := "flags/" + name + ".yaml"
					store.modes[key], store.delays[key] = hangSlow, tt.delay
				}

				begin := time.Now()
				run := runHangWith(t, store, time.Time{}, fastPoll, 8)

				want := ""

				if tt.changeAt > 0 {
					time.Sleep(tt.changeAt)
					synctest.Wait()

					for _, name := range names {
						store.put("flags/"+name+".yaml", flagFile(2))
					}

					want = "2"
				}

				served := servedAt(run, begin, count, want, time.Second, time.Hour)

				assert.Equal(t, tt.wantServed, served)
				assert.Equal(t, 8, store.mostReadsAtOnce())

				for _, name := range names {
					assert.Equal(t, 1, store.mostAtOnce("flags/"+name+".yaml"), "never two reads of %s", name)
				}

				run.stop(t)
			})
		})
	}
}

// One flag file never answers, thirty-nine are healthy, eight readers: after the start the thirty-nine are served in
// the pass, at their own speed; the pass ends one bound later; the hung one is reported `timeout` and counted as a slow
// read; every later change of the thirty-nine is served within the poll interval (the hung file costs no wait again).
func TestSource_Run_OneHungFileNeverHoldsTheHealthyOnes(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const count = 40

		store, names := bigStore(count)
		hung := "flags/" + names[10] + ".yaml"
		store.hang(hung, hangIgnore, flagFile(1))

		begin := time.Now()
		run := runHangWith(t, store, time.Time{}, fastPoll, 8)

		time.Sleep(fastBound - time.Nanosecond)
		synctest.Wait()
		assert.Empty(t, run.drain(), "the pass waits one bound for the hung file")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, begin.Add(fastBound), time.Now())

		last := setOf(run.drain(), "x.yaml")
		require.NotNil(t, last)
		assert.Len(t, filesOf(last), count-1)
		require.Len(t, last.Failed, 1)
		assert.Equal(t, flagsource.ReasonTimeout, last.Failed[0].Reason)
		assert.Equal(t, 1, run.src.Stats().SlowReads)

		// the passes run every 10 s while the hung file costs no wait: a change is served at the next pass, 7, 6 and 5 s
		// after it (the changes come 3, 4 and 5 s after the previous event)
		for round, version := range []int{2, 3, 4} {
			wantWait := time.Duration(7-round) * time.Second

			time.Sleep(3*time.Second + time.Duration(round)*time.Second)
			synctest.Wait()
			run.drain()

			changed := time.Now()

			for _, name := range names {
				if key := "flags/" + name + ".yaml"; key != hung {
					store.put(key, flagFile(version))
				}
			}

			waited := servedAt(run, changed, count-1, strconv.Itoa(version), time.Second, time.Minute)
			assert.Equal(t, wantWait, waited, "the change is served at the next pass, within the poll interval")
		}

		assert.Equal(t, 1, store.mostAtOnce(hung), "one read of the hung file, never a pile")

		close(store.release)
		run.stop(t)
	})
}

// Eight flag files hang, thirty-two are healthy, eight readers: the hung reads hold every reader, so the healthy
// files are not started (reported `timeout`, the last good version stays, no flag set is reported unusable). When the
// hung reads end, the healthy files are read. Main holds its readers the same way: its eight readers wait for the
// eight hung reads, and the other thirty-two files wait behind them.
func TestSource_Run_HungReadsHoldingEveryReaderLeaveTheHealthyFilesUnstartedNotLost(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const count = 40

		store, names := bigStore(count)
		run := runHangWith(t, store, time.Time{}, fastPoll, 8)

		time.Sleep(fastBound)
		synctest.Wait()
		require.Len(t, filesOf(setOf(run.drain(), "x.yaml")), count, "every file is served first")

		for i, name := range names {
			key := "flags/" + name + ".yaml"
			store.put(key, flagFile(2))

			if i < 8 {
				store.hang(key, hangIgnore, flagFile(1))
			}
		}

		time.Sleep(3 * fastBound)
		synctest.Wait()

		// no file answered: the event says the flag set is unusable now, which keeps the last good version at the
		// consumer (no flag vanishes), with the reason `timeout`
		last := setOf(run.drain(), "x.yaml")
		require.NotNil(t, last)
		assert.Equal(t, flagsource.KindUnreadable, last.Kind)
		assert.Equal(t, flagsource.ReasonTimeout, last.Reason)
		assert.Empty(t, filesOf(last))

		assert.Equal(t, 8, store.mostReadsAtOnce())
		assert.Equal(t, 8, run.src.Stats().SlowReads)

		// the store ends the hung reads (its own limit): the thirty-two are read
		for _, name := range names[:8] {
			store.hang("flags/"+name+".yaml", 0, "")
		}

		close(store.release)

		time.Sleep(2 * fastPoll)
		synctest.Wait()

		final := setOf(run.drain(), "x.yaml")
		require.NotNil(t, final)
		assert.Len(t, filesOf(final), count)
		assert.Empty(t, final.Failed)

		run.stop(t)
	})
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
