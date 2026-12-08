package polling_test

import (
	"fmt"
	"log/slog"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// apiKeyOf is the API key of flag set file i at version v: the key tells which version an event serves.
func apiKeyOf(i, version int) string { return fmt.Sprintf("k%02d-%d", i, version) }

// servedVersion is the version of the flag set file i that the event serves, or 0.
func servedVersion(event *flagsource.Event, i int) int {
	var version int

	_, err := fmt.Sscanf(string(event.Bytes), "apiKeys: [k"+fmt.Sprintf("%02d", i)+"-%d]", &version)
	if err != nil {
		return 0
	}

	return version
}

// setsStore is a store with count flag set files, each naming one flag file, whose reads take delay.
func setsStore(count int, delay time.Duration, version int) *delayStore {
	bodies := map[string]string{}

	for i := range count {
		name := fmt.Sprintf("f%02d", i)
		bodies[flagsDir+name+".yaml"] = flagFile(1)
		bodies[setFileKey(i)] = setOfFiles(apiKeyOf(i, version), name)
	}

	return &delayStore{memStore: newMemStore(bodies), slowPrefix: setsPrefix, delay: delay}
}

// setsOutcome is what a run of flag set files that change faster than they are read shows.
type setsOutcome struct {
	// firstAll is the instant by which every flag set file was served; worst is the longest change-to-serve of any
	// flag set file after that; behind is how many versions the oldest served file is behind at the end.
	firstAll         time.Duration
	worst            time.Duration
	behind           int
	events           int
	unreadable       int
	repeatedTimeouts int
}

// runSetsOverload runs count flag set files (read by readers, each read takes 25 s) that all change every 20 s, for
// 30 minutes of fake time, with the start deadline already past when the first pass starts. It reports the outcome.
func runSetsOverload(t *testing.T, count, readers int) setsOutcome {
	t.Helper()

	store := setsStore(count, 25*time.Second, 1)
	run := startOverload(t, store, readers, count, time.Now().Add(-time.Second))
	first := make([]time.Duration, count)
	prevKind := make(map[flagsource.Ref]flagsource.Kind, count)

	var out setsOutcome

	for time.Since(run.begin) < 30*time.Minute {
		run.step(20*time.Second, 20*time.Second, func(version int) {
			for i := range count {
				store.put(setFileKey(i), setOfFiles(apiKeyOf(i, version), fmt.Sprintf("f%02d", i)))
			}
		})

		events := run.drain()
		out.events += countSets(events)
		out.unreadable += len(unreadableSets(events))

		for idx := range events {
			event := &events[idx]
			if event.Kind == flagsource.KindUnreadable && event.Reason == flagsource.ReasonTimeout &&
				prevKind[event.Set] == flagsource.KindUnreadable {
				out.repeatedTimeouts++
			}

			if event.Kind != flagsource.KindPass {
				prevKind[event.Set] = event.Kind
			}

			noteServed(run, event, first)
		}
	}

	for i := range count {
		out.firstAll = max(out.firstAll, first[i])
		out.worst = max(out.worst, run.worst[i])
		out.behind = max(out.behind, len(run.changed)-run.served[i])
	}

	run.finish(t)

	return out
}

// setFileKey is the key of flag set file i.
func setFileKey(i int) string { return fmt.Sprintf("%ss%02d.yaml", setsPrefix, i) }

// noteServed records what a set event serves: the instant of the first one for each file, and then the versions.
func noteServed(run *overloadRun, event *flagsource.Event, first []time.Duration) {
	if event.Kind != flagsource.KindSet {
		return
	}

	for i := range first {
		version := servedVersion(event, i)

		switch {
		case version == 0:
		case first[i] == 0:
			first[i] = time.Since(run.begin)
		default:
			run.seen(i, version)
		}
	}
}

// Flag set files that are read slower than they change, more of them than readers, and a lane whose first pass starts
// after the start deadline (a source added by a reload): every flag set is served, and goes on being served at most one
// read behind. A flag set that was never served has the same wait bound as any object, so a read that outlasts the
// bound is applied at the next pass as a late answer. Main on the same store: every set served at 75 s and 125 s, the
// longest change-to-serve 160 s and 260 s; here 100 s and 150 s, 155 s and 255 s: later by one poll at first, and no
// set is left unserved.
func TestSource_Run_SetFilesNeverServedAreWaitedForAfterTheStartDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		count          int
		readers        int
		wantFirst      time.Duration
		wantWorst      time.Duration
		wantLate       int
		wantUnreadable int
		wantRepeated   int
	}{
		{name: "12 sets, 4 readers", count: 12, readers: 4, wantFirst: 100 * time.Second,
			wantWorst: 155 * time.Second, wantLate: 6, wantUnreadable: 292, wantRepeated: 0},
		{name: "40 sets, 8 readers", count: 40, readers: 8, wantFirst: 150 * time.Second,
			wantWorst: 255 * time.Second, wantLate: 8, wantUnreadable: 600, wantRepeated: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				got := runSetsOverload(t, tt.count, tt.readers)

				assert.Equal(t, tt.wantFirst, got.firstAll, "every set is served by then")
				assert.Equal(t, tt.wantWorst, got.worst, "the longest change-to-serve of any set")
				assert.Equal(t, tt.wantLate, got.behind, "versions behind at the end")
				assert.Equal(t, tt.wantUnreadable, got.unreadable, "unreadable timeout events during overload")
				assert.Equal(t, tt.wantRepeated, got.repeatedTimeouts, "timeout events emit on state change only")
				assert.LessOrEqual(t, got.unreadable, got.events+tt.count)
			})
		})
	}
}

// A source added by a reload after the start deadline gets a lane whose first pass starts late: its flag set files are
// not served yet; their reads have the bound of every object, and a read that outlasts it is applied at the next
// pass. Twelve sets, four readers, reads of 25 s, and the sets change every 20 s; main serves them 75 s after the add,
// here they are served 100 s after it.
func TestSource_SetSources_ASourceAddedAfterTheStartDeadlineServesItsSets(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := setsStore(12, 25*time.Second, 1)
		begin := time.Now()

		src, err := polling.New(&polling.Config{
			Backends:      map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
			Sources:       []polling.SourceSpec{{Connection: connSrc, Prefix: "none/"}},
			Concurrency:   4,
			DisableJitter: true,
			PollInterval:  fastPoll,
			StartDeadline: begin.Add(time.Minute),
			Logger:        slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)

		run := newRun(src)

		time.Sleep(10 * time.Minute)
		synctest.Wait()
		require.Zero(t, countSets(run.drain()), "nothing to serve before the add")

		added := time.Now()
		_, err = src.SetSources([]polling.SourceSpec{sourceSpec()})
		require.NoError(t, err)

		var served, version int

		for served < 12 && time.Since(added) < 10*time.Minute {
			time.Sleep(time.Second)
			synctest.Wait()

			// the sets change every 20 s, faster than they are read
			if time.Since(added) >= time.Duration(version)*20*time.Second {
				version++

				for i := range 12 {
					store.put(setFileKey(i), setOfFiles(apiKeyOf(i, version), fmt.Sprintf("f%02d", i)))
				}
			}

			served += countSets(run.drain())
		}

		assert.Equal(t, 12, served, "every set is served")
		assert.Equal(t, 100*time.Second, time.Since(added), "one poll after main")

		run.stop(t)
	})
}

// A flag file whose read is slower than it changes, in a set that was served: the answer of the slow read is applied
// at the next pass although the listing shows a newer version already, so the served version is one read old at most
// and keeps advancing. Main: the longest change-to-serve is 60 s, 3 versions behind at the end (50 s and 2 here).
func TestSource_Run_AFlagFileThatChangesFasterThanItIsReadKeepsAdvancing(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store, names := flagFilesStore(1, 25*time.Second)
		run := startOverload(t, store, 4, 1, time.Now().Add(-time.Second))

		for time.Since(run.begin) < 30*time.Minute {
			run.step(20*time.Second, 20*time.Second, func(version int) {
				store.put(flagsDir+names[0]+".yaml", flagFile(version))
			})

			last := setOf(run.drain(), "x.yaml")
			if last == nil || last.Kind != flagsource.KindSet {
				continue
			}

			version, err := strconv.Atoi(versionOf(last, flagsDir+names[0]+".yaml"))
			if err == nil {
				run.seen(0, version)
			}
		}

		assert.Equal(t, 50*time.Second, run.worst[0], "the longest change-to-serve")
		assert.Equal(t, 2, len(run.changed)-run.served[0], "versions behind at the end")

		run.finish(t)
	})
}

// A file that times out emits one KindUnreadable(timeout) event per state change: neither changing listing markers
// while blocked behind a busy reader nor transitioning between "not started" and "still runs" emits a duplicate event.
func TestSource_Run_TimeoutUnreadableEmitsOncePerStateChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup          func(t *testing.T) (*hangRun, func())
		name           string
		targetSet      string
		wantLastDetail string
		wantTimeouts   int
		wantSets       int
	}{
		{
			name:         "set file changing while waiting then timing out",
			targetSet:    setsPrefix + "b.yaml",
			wantTimeouts: 1,
			wantSets:     1,
			setup: func(t *testing.T) (*hangRun, func()) {
				t.Helper()

				setBKey := setsPrefix + "b.yaml"
				store := newHangStore(map[string]string{
					setsPrefix + "a.yaml": setA,
					setBKey:               "apiKeys: [key-b-1]\nflags:\n  - {key: flags/b.yaml}\n",
					fileA:                 flagFile(1),
					fileB:                 flagFile(1),
				})
				store.hang(setsPrefix+"a.yaml", hangIgnore, setA)
				store.hang(setBKey, hangSlow, "")
				store.delays[setBKey] = 25 * time.Second

				run := runHangWith(t, store, time.Time{}, fastPoll, 1)

				return run, func() {
					// b changes while waiting for a reader, then a finishes so b starts running and hits its bound
					time.Sleep(3*fastBound + fastPoll)
					synctest.Wait()
					store.put(setBKey, "apiKeys: [key-b-2]\nflags:\n  - {key: flags/b.yaml}\n")

					time.Sleep(2 * fastPoll)
					synctest.Wait()
					close(store.release)

					time.Sleep(4 * fastBound)
					synctest.Wait()
				}
			},
		},
		{
			name:         "flag files of a set moving from not started to timed out",
			targetSet:    setsPrefix + "x.yaml",
			wantTimeouts: 1,
			wantSets:     2,
			setup: func(t *testing.T) (*hangRun, func()) {
				t.Helper()

				const (
					hangFile = "flags/a_hang.yaml"
					slowFile = "flags/b_slow.yaml"
				)

				store := newHangStore(map[string]string{
					setsPrefix + "h.yaml": "apiKeys: [key-h]\nflags:\n  - {key: " + hangFile + "}\n",
					setsPrefix + "x.yaml": "apiKeys: [key-x]\nflags:\n  - {key: " + slowFile + "}\n",
					hangFile:              flagFile(1),
					slowFile:              flagFile(1),
				})

				run := runHangWith(t, store, time.Time{}, fastPoll, 1)

				return run, func() {
					time.Sleep(fastBound + time.Second)
					synctest.Wait()

					store.hang(hangFile, hangIgnore, flagFile(1))
					store.put(hangFile, flagFile(2))
					store.modes[slowFile] = hangSlow
					store.delays[slowFile] = 25 * time.Second
					store.put(slowFile, flagFile(2))

					// x.yaml waits behind hangFile (notStarted), then hangFile releases so slowFile starts and times out
					time.Sleep(4 * fastBound)
					synctest.Wait()
					close(store.release)

					time.Sleep(4 * fastBound)
					synctest.Wait()
				}
			},
		},
		{
			name:           "prefix replacement updates named failing file",
			targetSet:      setsPrefix + "p.yaml",
			wantLastDetail: fileB,
			wantTimeouts:   2,
			wantSets:       1,
			setup: func(t *testing.T) (*hangRun, func()) {
				t.Helper()

				store := newHangStore(map[string]string{
					setsPrefix + "p.yaml": "apiKeys: [key-p]\nflags:\n  - {prefix: flags/}\n",
					fileA:                 flagFile(1),
				})
				store.hang(fileA, hangIgnore, flagFile(1))

				run := runHangWith(t, store, time.Time{}, fastPoll, 1)

				return run, func() {
					// fileA hangs until the bound, then leaves the prefix and fileB hangs until the bound
					time.Sleep(fastBound + time.Second)
					synctest.Wait()

					store.remove(fileA)
					store.put(fileB, flagFile(1))
					store.hang(fileB, hangIgnore, flagFile(1))

					time.Sleep(2 * fastBound)
					synctest.Wait()
					close(store.release)

					time.Sleep(2 * fastPoll)
					synctest.Wait()
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				run, drive := tt.setup(t)
				drive()

				var (
					timeouts, sets int
					lastDetail     string
				)

				for _, event := range run.drain() {
					if event.Set.Key != tt.targetSet {
						continue
					}

					switch event.Kind {
					case flagsource.KindUnreadable:
						assert.Equal(t, flagsource.ReasonTimeout, event.Reason)
						lastDetail = event.Detail

						timeouts++
					case flagsource.KindSet:
						sets++
					case flagsource.KindGone, flagsource.KindPass:
					}
				}

				assert.Equal(t, tt.wantTimeouts, timeouts)
				assert.Equal(t, tt.wantSets, sets)

				if tt.wantLastDetail != "" {
					assert.Contains(t, lastDetail, tt.wantLastDetail)
				}

				run.stop(t)
			})
		})
	}
}
