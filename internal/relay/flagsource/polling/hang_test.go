package polling_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const (
	// setBoth names two flag files; setOnlyC one, so that two flag sets of one source can be told apart.
	setBoth  = "apiKeys: [key-ab]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"
	setOK    = "apiKeys: [key-ok]\nflags:\n  - {key: flags/ok.yaml}\n"
	setOnlyC = "apiKeys: [key-c]\nflags:\n  - {key: flags/c.yaml}\n"
	setSeg   = "apiKeys: [key-s]\nflags:\n  - {key: flags/a.yaml}\nsegments:\n  - {key: segs/s.yaml}\n"
	fileC    = "flags/c.yaml"
	fileSeg  = "segs/s.yaml"
	fileOK   = "flags/ok.yaml"
	hangPoll = time.Minute
	// slowRead is the time one read of the slow store takes; the interval of the passes of the tests of slow reads.
	slowRead  = 45 * time.Second
	fastPoll  = 10 * time.Second
	fastBound = fastPoll
)

const (
	// hangHonour blocks until its context ends, as a store must.
	hangHonour hangMode = iota + 1
	// hangIgnore blocks until released, ignores its context and then answers with the bytes it was given: a store that
	// returns an old version late.
	hangIgnore
	// hangSlow answers what the store holds when the read began, after its delay, and ignores the cancellation.
	hangSlow
	// hangSlowHonour answers what the store holds when the read began, after its delay, unless its context ends first.
	hangSlowHonour
	// hangDeadline answers at once with the deadline error of the store's own request timeout.
	hangDeadline
	// hangLimited answers at once that the request limit of the connection is reached.
	hangLimited
)

// hangMode is what a read of a key does.
type hangMode int

// hangStore is a store whose reads of chosen keys hang.
type hangStore struct {
	*memStore

	// active counts the reads of each key that run now, most is the highest count seen, order is the key of each read in
	// the order they began, total counts the reads of all keys that run now and mostTotal is the highest count seen.
	modes     map[string]hangMode
	release   chan struct{}
	stale     map[string][]byte
	delays    map[string]time.Duration
	active    map[string]int
	most      map[string]int
	total     int
	mostTotal int
	// listDelay is the time a listing takes, on the clock of the test.
	listDelay time.Duration
	hmu       sync.Mutex
	answered  sync.Once
}

// logBuf is a log sink that the readers and the test share.
type logBuf struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

type hangRun struct {
	src    *polling.Source
	logs   *logBuf
	out    chan flagsource.Event
	cancel context.CancelFunc
	done   chan error
	// ended are the events that end a pass, as drain took them.
	ended []flagsource.Event
}

func newHangStore(files map[string]string) *hangStore {
	return &hangStore{
		memStore: newMemStore(files), modes: map[string]hangMode{}, stale: map[string][]byte{},
		release: make(chan struct{}), delays: map[string]time.Duration{}, active: map[string]int{},
		most: map[string]int{},
	}
}

func (h *hangStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	h.hmu.Lock()
	mode, stale, delay := h.modes[req.Key], h.stale[req.Key], h.delays[req.Key]
	h.active[req.Key]++
	h.most[req.Key] = max(h.most[req.Key], h.active[req.Key])
	h.total++
	h.mostTotal = max(h.mostTotal, h.total)
	h.hmu.Unlock()

	defer func() {
		h.hmu.Lock()
		h.total--
		h.active[req.Key]--
		h.hmu.Unlock()
	}()

	switch mode {
	case hangLimited:
		return objectstore.Object{}, fmt.Errorf("get: %w", ratelimit.ErrRateLimited)
	case hangSlow:
		obj, err := h.memStore.Get(ctx, req)

		//idioms:allow nosleep: fake store delay runs inside synctest bubbles
		time.Sleep(delay)

		return obj, err
	case hangSlowHonour:
		obj, err := h.memStore.Get(ctx, req)

		select {
		case <-time.After(delay):
			return obj, err
		case <-ctx.Done():
			return objectstore.Object{}, fmt.Errorf("get: %w", context.Cause(ctx))
		}
	case hangDeadline:
		return objectstore.Object{}, fmt.Errorf("get: %w", context.DeadlineExceeded)
	case hangHonour:
		h.memStore.gets.Add(1)
		h.memStore.mu.Lock()
		h.memStore.getsByKey[req.Key]++
		h.memStore.mu.Unlock()

		<-ctx.Done()

		return objectstore.Object{}, fmt.Errorf("get: %w", context.Cause(ctx))
	case hangIgnore:
		h.memStore.gets.Add(1)
		h.memStore.mu.Lock()
		h.memStore.getsByKey[req.Key]++
		h.memStore.mu.Unlock()

		<-h.release

		return objectstore.Object{Bytes: stale, ETag: etagOf(stale), Marker: etagOf(stale)}, nil
	}

	return h.memStore.Get(ctx, req)
}

// List is the listing of the memory store, after listDelay.
func (h *hangStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	//idioms:allow nosleep: fake store list delay runs inside synctest bubbles
	time.Sleep(h.listDelay)

	return h.memStore.List(ctx, req)
}

// slow makes the reads of the flag file b take delay each: the store ignores the cancellation.
func (h *hangStore) slow(delay time.Duration) {
	h.hmu.Lock()
	defer h.hmu.Unlock()

	h.delays[fileB] = delay
	h.modes[fileB] = hangSlow
}

// mostAtOnce is the highest number of reads of the key that ran at the same time.
func (h *hangStore) mostAtOnce(key string) int {
	h.hmu.Lock()
	defer h.hmu.Unlock()

	return h.most[key]
}

// mostReadsAtOnce is the highest number of reads of all keys that ran at the same time.
func (h *hangStore) mostReadsAtOnce() int {
	h.hmu.Lock()
	defer h.hmu.Unlock()

	return h.mostTotal
}

// answer ends the reads that wait in hangIgnore.
func (h *hangStore) answer() {
	h.answered.Do(func() { close(h.release) })
}

// takes sets the time a read of the key takes in the slow modes.
func (h *hangStore) takes(key string, delay time.Duration) {
	h.hmu.Lock()
	defer h.hmu.Unlock()

	h.delays[key] = delay
}

func (h *hangStore) hang(key string, mode hangMode, staleBody string) {
	h.hmu.Lock()
	defer h.hmu.Unlock()

	if mode == 0 {
		delete(h.modes, key)

		return
	}

	h.modes[key] = mode
	h.stale[key] = []byte(staleBody)
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, err := l.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("log: %w", err)
	}

	return n, nil
}

func (l *logBuf) lines(part string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	var out []string

	for line := range strings.SplitSeq(l.buf.String(), "\n") {
		if strings.Contains(line, part) {
			out = append(out, line)
		}
	}

	return out
}

// runHang runs the source on the store; start is the start deadline (zero is none).
func runHang(t *testing.T, store *hangStore, start time.Time) *hangRun {
	t.Helper()

	return runHangWith(t, store, start, hangPoll, 4)
}

// runHangWith is runHang with the poll interval and the number of readers.
func runHangWith(
	t *testing.T, store *hangStore, start time.Time, interval time.Duration, readers int, more ...polling.SourceSpec,
) *hangRun {
	t.Helper()

	return runHangTuned(t, store, start, interval, readers, 0, more...)
}

// runHangTuned is runHangWith with the bound of one pass (zero is the default).
func runHangTuned(
	t *testing.T, store *hangStore, start time.Time, interval time.Duration, readers int, passTimeout time.Duration,
	more ...polling.SourceSpec,
) *hangRun {
	t.Helper()

	logs := &logBuf{}

	src, err := polling.New(&polling.Config{
		PassTimeout: passTimeout,
		Backends:    map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
		Sources: append(
			[]polling.SourceSpec{sourceSpec()},
			more...),
		Concurrency:   readers,
		DisableJitter: true,
		PollInterval:  interval,
		StartDeadline: start,
		Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
	})
	require.NoError(t, err)

	run := newRun(src)
	run.logs = logs

	return run
}

// newRun runs the source until the run is stopped.
func newRun(src *polling.Source) *hangRun {
	ctx, cancel := context.WithCancel(context.Background())
	run := &hangRun{
		src:    src,
		out:    make(chan flagsource.Event, 4096),
		cancel: cancel,
		done:   make(chan error, 1),
	}

	go func() { run.done <- src.Run(ctx, run.out) }()

	return run
}

func (r *hangRun) drain() []flagsource.Event {
	var events []flagsource.Event

	for {
		select {
		case event := <-r.out:
			if event.Kind != flagsource.KindPass {
				events = append(events, event)

				continue
			}

			r.ended = append(r.ended, event)
		default:
			return events
		}
	}
}

func (r *hangRun) stop(t *testing.T) {
	t.Helper()

	r.cancel()
	synctest.Wait()
	require.NoError(t, <-r.done)
}

func setOf(events []flagsource.Event, key string) *flagsource.Event {
	// the newest event of the flag set
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Set.Key == setsPrefix+key {
			return &events[i]
		}
	}

	return nil
}

func filesOf(event *flagsource.Event) map[string]string {
	out := map[string]string{}
	for _, file := range event.Files {
		out[file.Ref.Key] = string(file.Bytes)
	}

	return out
}

func hangFiles() map[string]string {
	return map[string]string{
		setsPrefix + "ab.yaml": setBoth,
		setsPrefix + "c.yaml":  setOnlyC,
		fileA:                  flagFile(1),
		fileB:                  flagFile(2),
		fileC:                  flagFile(3),
	}
}

// Cold start is main's: nothing is served yet, so a flag file that hangs holds the first pass until the start deadline,
// then it is a failed file of its flag set (the request ends with the deadline), and another flag set of the source is
// served in the same pass. Nothing is sent before.
func TestSource_Run_ColdStartAHangingFileHoldsThePassUntilTheStartDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		store := newHangStore(hangFiles())
		store.hang(fileB, hangHonour, "")

		run := runHang(t, store, begin.Add(startBound))

		synctest.Wait()
		assert.Empty(t, run.drain(), "nothing is sent while the read of b runs")

		time.Sleep(startBound - time.Nanosecond)
		synctest.Wait()
		assert.Empty(t, run.drain(), "nothing is sent before the start deadline")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, begin.Add(startBound), time.Now())

		events := run.drain()
		both, other := setOf(events, "ab.yaml"), setOf(events, "c.yaml")
		require.NotNil(t, both)
		require.NotNil(t, other)
		assert.Equal(t, map[string]string{fileA: flagFile(1)}, filesOf(both))
		require.Len(t, both.Failed, 1)
		assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: fileB}, both.Failed[0].Ref)
		assert.Equal(t, flagsource.ReasonTimeout, both.Failed[0].Reason)
		assert.Equal(t, map[string]string{fileC: flagFile(3)}, filesOf(other))
		assert.Empty(t, other.Failed)

		run.stop(t)
	})
}

// A flag file that hangs for ever at a cold start is told as a timeout at the start deadline and as a timeout at the
// passes after it: one cause, one reason, so that an operator is not sent first to the store and then to the file.
func TestSource_Run_ColdStartAHungFileHasOneReasonAtEveryPass(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		store := newHangStore(hangFiles())
		store.hang(fileB, hangHonour, "")

		run := runHang(t, store, begin.Add(startBound))

		var told []flagsource.Reason

		for range 8 {
			time.Sleep(startBound / 2)
			synctest.Wait()

			for _, event := range run.drain() {
				for _, failed := range event.Failed {
					assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: fileB}, failed.Ref)

					told = append(told, failed.Reason)
				}
			}
		}

		require.NotEmpty(t, told, "the hung file is told")

		for _, reason := range told {
			assert.Equal(t, flagsource.ReasonTimeout, reason)
		}

		run.stop(t)
	})
}

// A request timeout of the store itself is a failed read of the store (unavailable), at the start and after it, and
// never the timeout of the start deadline: only a read that the start deadline ended is that.
func TestSource_Run_AStoreDeadlineBeforeTheStartDeadlineIsAFailedRead(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		store := newHangStore(hangFiles())
		store.hang(fileB, hangDeadline, "")

		run := runHang(t, store, begin.Add(startBound))

		synctest.Wait()

		events := run.drain()
		both := setOf(events, "ab.yaml")
		require.NotNil(t, both)
		require.Len(t, both.Failed, 1)
		assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: fileB}, both.Failed[0].Ref)
		assert.Equal(t, flagsource.ReasonUnavailable, both.Failed[0].Reason)
		assert.Contains(t, both.Failed[0].Detail, "the store could not be read now")

		run.stop(t)
	})
}

// Which store trouble an operator sees at a cold start, as the status of the source shows it (the last error names the
// connection) and as the flag set shows it (the reason of the failed file or flag set): a dead store is told as a
// connection that cannot be read, with the reason timeout for its files; one hung file among healthy ones is the
// timeout of that file alone and the connection is not in trouble; a healthy store whose listing is slow serves
// everything and shows nothing.
func TestSource_Run_ColdStartWhatTheOperatorSeesOfASlowStore(t *testing.T) {
	t.Parallel()

	const trouble = "cannot read the connection"

	tests := []struct {
		// setup shapes the store before the run
		setup func(store *hangStore)
		name  string
		// wantTrouble is the text that the last error holds, empty when there is no error
		wantTrouble string
		// wantReasons is the reason of each failed file of the flag set ab.yaml, wantKind its kind
		wantReasons []flagsource.Reason
		wantAt      time.Duration
		wantKind    flagsource.Kind
	}{
		{
			name: "a dead store at start-up",
			setup: func(store *hangStore) {
				for _, key := range []string{setsPrefix + "ab.yaml", setsPrefix + "c.yaml", fileA, fileB, fileC} {
					store.hang(key, hangHonour, "")
				}
			},
			wantKind:    flagsource.KindUnreadable,
			wantTrouble: trouble,
			wantAt:      startBound,
		},
		{
			name:        "one hung file among healthy ones",
			setup:       func(store *hangStore) { store.hang(fileB, hangHonour, "") },
			wantKind:    flagsource.KindSet,
			wantReasons: []flagsource.Reason{flagsource.ReasonTimeout},
			wantAt:      startBound,
		},
		{
			name:     "a healthy store whose first listing is slow (two listings of 15 s)",
			setup:    func(store *hangStore) { store.listDelay = 15 * time.Second },
			wantKind: flagsource.KindSet,
			wantAt:   30 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				store := newHangStore(hangFiles())
				tt.setup(store)

				run := runHang(t, store, begin.Add(startBound))

				time.Sleep(tt.wantAt - time.Nanosecond)
				synctest.Wait()
				assert.Empty(t, run.drain(), "nothing is sent before")

				time.Sleep(time.Nanosecond)
				synctest.Wait()

				set := setOf(run.drain(), "ab.yaml")
				require.NotNil(t, set)
				assert.Equal(t, tt.wantKind, set.Kind)

				reasons := make([]flagsource.Reason, 0, len(set.Failed))
				for _, failed := range set.Failed {
					reasons = append(reasons, failed.Reason)
				}

				if tt.wantReasons == nil {
					assert.Empty(t, reasons)
				} else {
					assert.Equal(t, tt.wantReasons, reasons)
				}

				last := run.src.Stats().LastError
				if tt.wantTrouble == "" {
					assert.Empty(t, last, "the status shows no trouble")
				} else {
					assert.Contains(t, last, tt.wantTrouble)
					assert.NotEmpty(t, run.logs.lines(tt.wantTrouble), "the log names the connection")
				}

				run.stop(t)
			})
		})
	}
}

// After the start the same holds, pass after pass: a store that answers none of the reads of a pass (every object of
// the connection changed and hangs) is the trouble of the connection, in the status and in the log; the reads of one
// object that hangs, among objects that answer or that need no request, are the timeout of that object only.
func TestSource_Run_AfterTheStartOnlyAStoreThatAnswersNothingIsTroubleOfTheConnection(t *testing.T) {
	t.Parallel()

	const trouble = "cannot read the connection"

	tests := []struct {
		name string
		// changed are the numbers of the flag files that change and, of these, hung the ones that then hang; the flag
		// set file changes and hangs when allHang is set (then no flag file is asked for)
		changed     []int
		hung        []int
		allHang     bool
		wantTrouble bool
		wantSlow    int
	}{
		{name: "the flag set file changes and hangs", allHang: true, wantTrouble: true, wantSlow: 1},
		{name: "every file changes and one hangs", changed: []int{0, 1, 2}, hung: []int{1}, wantSlow: 1},
		{
			name:     "one file changes and hangs, the others need no request",
			changed:  []int{1},
			hung:     []int{1},
			wantSlow: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				store, names := bigStore(3)
				run := runHangWith(t, store, time.Time{}, fastPoll, 4)

				time.Sleep(fastBound + time.Second)
				synctest.Wait()
				require.Len(t, filesOf(setOf(run.drain(), "x.yaml")), 3, "every file is served first")
				require.Empty(t, run.src.Stats().LastError)

				if tt.allHang {
					store.put(setsPrefix+"x.yaml", setOfFiles("key-x", names...)+"# changed\n")
					store.hang(setsPrefix+"x.yaml", hangHonour, "")
				}

				for _, i := range tt.changed {
					store.put("flags/"+names[i]+".yaml", flagFile(2))
				}

				for _, i := range tt.hung {
					store.hang("flags/"+names[i]+".yaml", hangHonour, "")
				}

				time.Sleep(3 * fastBound)
				synctest.Wait()

				assert.Equal(t, tt.wantSlow, run.src.Stats().SlowReads, "the hung reads were made")

				last := run.src.Stats().LastError
				if tt.wantTrouble {
					assert.Contains(t, last, trouble)
					assert.NotEmpty(t, run.logs.lines(trouble), "the log names the connection")
				} else {
					assert.Empty(t, last, "the connection is not in trouble")
					assert.Empty(t, run.logs.lines(trouble))
				}

				run.stop(t)
			})
		})
	}
}

// versionOf is the number v of the flag file served for the object in the event: "{v: N}".
func versionOf(event *flagsource.Event, key string) string {
	body := filesOf(event)[key]
	start := strings.Index(body, "{v: ")

	if start < 0 {
		return ""
	}

	return body[start+len("{v: ") : start+strings.Index(body[start:], "}")]
}

// Cold start, a store whose read of b takes 30 s and succeeds, start deadline 1 min: main serves the flag set at 30 s,
// with its flags. So does the pass: no event comes before (no unusable flag set), and the read is not slow.
func TestSource_Run_ColdStartASlowHealthyFileIsServedWhenItsReadEnds(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const delay = 30 * time.Second

		begin := time.Now()
		store := newHangStore(hangFiles())
		store.slow(delay)

		run := runHang(t, store, begin.Add(startBound))

		time.Sleep(delay - time.Nanosecond)
		synctest.Wait()
		assert.Empty(t, run.drain(), "no flag set is sent, none is reported unusable, before the read ends")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, begin.Add(delay), time.Now())

		events := run.drain()
		assert.Empty(t, unreadableSets(events))

		both := setOf(events, "ab.yaml")
		require.NotNil(t, both)
		require.NotNil(t, setOf(events, "c.yaml"))
		assert.Equal(t, map[string]string{fileA: flagFile(1), fileB: flagFile(2)}, filesOf(both))
		assert.Empty(t, both.Failed)
		assert.Zero(t, run.src.Stats().SlowReads)
		assert.Equal(t, 1, store.getsOf(fileB), "no second request for b")

		run.stop(t)
	})
}

// After the start a read of 45 s per pass with an interval of 10 s: the content of b is served, each change of b
// arrives within the time of one read (not for ever), and there is never a second read of b at once.
func TestSource_Run_AfterTheStartASlowFileIsServedWithItsReadTime(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		store.slow(slowRead)

		run := runHangWith(t, store, time.Time{}, fastPoll, 4)

		time.Sleep(slowRead)
		synctest.Wait()

		first := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, first)
		assert.Equal(t, "2", versionOf(first, fileB), "b is served although its read takes longer than the bound")

		for version := 20; version <= 40; version += 10 {
			store.put(fileB, flagFile(version))

			changed := time.Now()
			seen := ""

			// the change is applied one read after it was noticed: the pass notices it at once or at the next interval
			for time.Since(changed) <= fastPoll+slowRead+time.Second && seen != strconv.Itoa(version) {
				time.Sleep(time.Second)
				synctest.Wait()

				if event := setOf(run.drain(), "ab.yaml"); event != nil {
					seen = versionOf(event, fileB)
				}
			}

			assert.Equal(t, strconv.Itoa(version), seen, "the change arrives within the read time of the store")
			assert.LessOrEqual(t, time.Since(changed), fastPoll+slowRead+time.Second)
		}

		assert.Equal(t, 1, store.mostAtOnce(fileB), "never two reads of b at once")
		assert.Equal(t, 4, store.getsOf(fileB), "one read for the first version and one for each change")

		run.stop(t)
	})
}

// The pass stops waiting at the bound, the read is not cancelled there: a store that honours cancellation and needs
// 45 s for b serves b when its read ends, with one request, although the bound of the wait is 10 s.
func TestSource_Run_AReadIsNotCancelledAtTheBound(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		store.modes[fileB], store.delays[fileB] = hangSlowHonour, slowRead

		begin := time.Now()
		run := runHangWith(t, store, time.Time{}, fastPoll, 4)

		time.Sleep(slowRead - time.Nanosecond)
		synctest.Wait()

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, begin.Add(slowRead), time.Now())

		joined := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, joined)
		assert.Equal(t, map[string]string{fileA: flagFile(1), fileB: flagFile(2)}, filesOf(joined))
		assert.Equal(t, 1, store.getsOf(fileB), "one request: the read ran on past the bound")

		run.stop(t)
	})
}

// A read that ends at the bound: just before it, the answer is served in the pass and the file is not reported as slow;
// at the instant and just after it the pass goes on without the file and the answer joins at once, as a later event,
// with no second request. (The order of two timers of one instant is the scheduler's, so the instant itself is pinned
// by what must hold either way: the answer is never lost.)
func TestSource_Run_AnAnswerAroundTheBoundIsNeverLost(t *testing.T) {
	t.Parallel()

	for _, tcase := range []struct {
		name     string
		delay    time.Duration
		wantSlow bool
		exact    bool
	}{
		{name: "just before", delay: fastBound - time.Nanosecond},
		{name: "at the bound", delay: fastBound, exact: true},
		{name: "just after", delay: fastBound + time.Nanosecond, wantSlow: true},
	} {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				store := newHangStore(hangFiles())
				run := runHangWith(t, store, time.Time{}, fastPoll, 4)

				synctest.Wait()
				run.drain()

				store.put(fileB, flagFile(20))
				store.slow(tcase.delay)

				time.Sleep(fastPoll + fastBound + time.Second)
				synctest.Wait()

				event := setOf(run.drain(), "ab.yaml")
				require.NotNil(t, event)
				assert.Equal(t, "20", versionOf(event, fileB), "the answer is served")
				assert.Empty(t, event.Failed)
				assert.Equal(t, 2, store.getsOf(fileB), "the first read and this one: no second request")

				if !tcase.exact {
					warned := run.logs.lines("the read of an object reached its time bound")
					assert.Equal(t, tcase.wantSlow, len(warned) == 1)
				}

				run.stop(t)
			})
		})
	}
}

// A store that ignores the cancellation and answers an old version: the read that started last is the one that is
// applied. The answer of the slow read of b is old content under a marker that the listing does not name, so the pass
// that takes it reads b again, and a client never goes back to an older version.
func TestSource_Run_ALateOldAnswerNeverMakesAClientGoBack(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		run := runHang(t, store, time.Time{})

		synctest.Wait()
		run.drain()

		store.put(fileB, flagFile(20))
		store.hang(fileB, hangIgnore, flagFile(2))

		for range 3 {
			time.Sleep(hangPoll)
			synctest.Wait()
		}

		assert.Equal(t, 2, store.getsOf(fileB), "the first read, and the one that hangs: no more while it runs")
		assert.Equal(t, 1, store.mostAtOnce(fileB))

		for _, event := range run.drain() {
			assert.NotEqual(t, "2", versionOf(&event, fileB), "no event with the old content")
		}

		store.hang(fileB, 0, "")
		close(store.release)
		synctest.Wait()

		back := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, back)
		assert.Equal(t, "20", versionOf(back, fileB), "the pass that took the late answer read the newest version")
		assert.Empty(t, back.Failed)
		assert.Equal(t, 3, store.getsOf(fileB))

		run.stop(t)
	})
}

// Two objects, the slow one answers after the fast one changed again: no event carries a version of a that is older
// than one before it, and the end state is the newest of both.
func TestSource_Run_AnswersOutOfOrderAcrossObjectsNeverGoBack(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		run := runHangWith(t, store, time.Time{}, fastPoll, 4)

		synctest.Wait()
		run.drain()

		store.put(fileB, flagFile(20))
		store.slow(slowRead)

		var seenA []string

		for version := 10; version <= 14; version++ {
			store.put(fileA, flagFile(version))
			time.Sleep(fastPoll)
			synctest.Wait()

			for _, event := range run.drain() {
				if event.Set.Key == setsPrefix+"ab.yaml" {
					seenA = append(seenA, versionOf(&event, fileA))
				}
			}
		}

		time.Sleep(slowRead)
		synctest.Wait()

		for _, event := range run.drain() {
			if event.Set.Key == setsPrefix+"ab.yaml" {
				seenA = append(seenA, versionOf(&event, fileA))
				assert.Equal(t, "20", versionOf(&event, fileB))
			}
		}

		assert.True(t, slices.IsSorted(seenA), "a never goes back: %v", seenA)
		assert.Equal(t, "14", seenA[len(seenA)-1])
		assert.Equal(t, 1, store.mostAtOnce(fileB))

		run.stop(t)
	})
}

// The lane stops (shutdown) while a slow read runs: Run returns at once, the late answer is dropped, and nothing is
// left behind when the store lets the read go.
func TestSource_Run_AStopWhileASlowReadRunsReturnsAtOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		run := runHangWith(t, store, time.Time{}, fastPoll, 4)

		synctest.Wait()
		run.drain()

		store.put(fileB, flagFile(20))
		store.slow(slowRead)

		time.Sleep(fastPoll + fastBound)
		synctest.Wait()
		require.Equal(t, 1, run.src.Stats().SlowReads)

		run.drain()

		stopped := time.Now()

		run.stop(t)
		assert.Equal(t, stopped, time.Now(), "Run returned at once")

		time.Sleep(slowRead)
		synctest.Wait()
		assert.Empty(t, run.drain(), "the late answer is dropped")
	})
}

// The place of a slow read is removed by SetSources: its lane stops at once and the late answer is never sent.
func TestSource_SetSources_RemovingThePlaceOfASlowReadDropsTheLateAnswer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		run := runHangWith(t, store, time.Time{}, fastPoll, 4)

		synctest.Wait()
		run.drain()

		store.put(fileB, flagFile(20))
		store.slow(slowRead)

		time.Sleep(fastPoll + fastBound)
		synctest.Wait()
		require.Equal(t, 1, run.src.Stats().SlowReads)

		_, err := run.src.SetSources(nil)
		require.NoError(t, err)

		time.Sleep(slowRead)
		synctest.Wait()

		assert.Zero(t, run.src.Stats().SlowReads, "the read ended")

		for _, event := range run.drain() {
			assert.NotEqual(t, "20", versionOf(&event, fileB), "the late answer is dropped")
		}

		run.stop(t)
	})
}

// Three objects of a connection hang and the store ignores the cancellation: every other object of the connection
// still gets a read (four readers, three of them held by the hung reads), the pass waits one bound for the hung ones,
// and the healthy files are served in that pass.
func TestSource_Run_HungObjectsDoNotStarveTheHealthyOnes(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		files := map[string]string{}

		var set strings.Builder

		_, _ = set.WriteString("apiKeys: [key-x]\nflags:\n")

		for _, name := range []string{"h1", "h2", "h3", "g1", "g2", "g3", "g4", "g5"} {
			key := "flags/" + name + ".yaml"
			files[key] = flagFile(1)
			_, _ = set.WriteString("  - {key: " + key + "}\n")
		}

		files[setsPrefix+"x.yaml"] = set.String()
		store := newHangStore(files)

		for _, name := range []string{"h1", "h2", "h3"} {
			store.hang("flags/"+name+".yaml", hangIgnore, flagFile(1))
		}

		begin := time.Now()
		run := runHangWith(t, store, time.Time{}, fastPoll, 4)

		time.Sleep(3 * fastBound)
		synctest.Wait()

		assert.Equal(t, begin.Add(3*fastBound), time.Now())

		events := run.drain()
		require.NotEmpty(t, events)
		last := setOf(events, "x.yaml")
		require.NotNil(t, last)

		served := filesOf(last)
		for _, name := range []string{"g1", "g2", "g3", "g4", "g5"} {
			assert.Contains(t, served, "flags/"+name+".yaml", "the healthy file is served")
		}

		for _, failed := range last.Failed {
			assert.Positive(t, store.getsOf(failed.Ref.Key), "no object is reported without a read: %s", failed.Ref.Key)
			assert.Equal(t, flagsource.ReasonTimeout, failed.Reason)
		}

		assert.Len(t, last.Failed, 3)

		for _, name := range []string{"h1", "h2", "h3"} {
			assert.Equal(t, 1, store.mostAtOnce("flags/"+name+".yaml"), "one read of a hung object, never a pile")
		}

		close(store.release)
		run.stop(t)
	})
}

// A flag set file that was never served and whose read hangs (whether the store ends it with the context or not) does
// not freeze the other flag sets of its source: at the read bound it is left out of the pass, the good set is updated
// by every pass for ten minutes, and the hung file is told once.
func TestSource_Run_AHungFlagSetFileThatWasNeverServedLeavesTheOthersUpdating(t *testing.T) {
	t.Parallel()

	modes := []struct {
		name string
		mode hangMode
	}{{"honours the context", hangHonour}, {"ignores the context", hangIgnore}}

	for _, tt := range modes {
		t.Run(tt.name,
			func(t *testing.T) {
				t.Parallel()

				synctest.Test(t, func(t *testing.T) {
					store := newHangStore(map[string]string{
						setsPrefix + "ok.yaml":  setOK,
						fileOK:                  flagFile(1),
						setsPrefix + "bad.yaml": setOnlyC,
						fileC:                   flagFile(1),
					})
					store.hang(setsPrefix+"bad.yaml", tt.mode, setOnlyC)

					run := runHangWith(t, store, time.Now().Add(-time.Second), fastPoll, 4)

					var told, updates int

					for version := 2; version < 12; version++ {
						time.Sleep(time.Minute - 2*fastPoll)
						synctest.Wait()

						store.put(fileOK, flagFile(version))

						time.Sleep(2 * fastPoll)
						synctest.Wait()

						events := run.drain()

						if got := setOf(events, "ok.yaml"); got != nil {
							assert.Equal(t, map[string]string{fileOK: flagFile(version)}, filesOf(got))

							updates++
						}

						if bad := setOf(events, "bad.yaml"); bad != nil {
							assert.Equal(t, flagsource.KindUnreadable, bad.Kind)

							told++
						}
					}

					assert.Equal(t, 10, updates, "the good set is updated every minute for ten minutes")
					assert.LessOrEqual(t, told, 1, "the hung file is told once, not at every pass")

					close(store.release)
					run.stop(t)
				})
			})
	}
}

// A segments file that hangs is a failed segments file, as a flag file is: the event names it with its kind and the
// reason, and the flag file of the same flag set is sent.
func TestSource_Run_ColdStartAHangingSegmentsFileIsAFailedFileAtTheStartDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		store := newHangStore(
			map[string]string{setsPrefix + "s.yaml": setSeg, fileA: flagFile(1), fileSeg: "segment: {}\n"},
		)
		store.hang(fileSeg, hangHonour, "")

		run := runHang(t, store, begin.Add(startBound))

		synctest.Wait()

		time.Sleep(startBound)
		synctest.Wait()

		assert.Equal(t, begin.Add(startBound), time.Now())

		event := setOf(run.drain(), "s.yaml")
		require.NotNil(t, event)
		assert.Equal(t, map[string]string{fileA: flagFile(1)}, filesOf(event))
		require.Len(t, event.Failed, 1)
		assert.Equal(t, flagsource.FileSegments, event.Failed[0].Kind)
		assert.Equal(t, flagsource.ReasonTimeout, event.Failed[0].Reason)

		run.stop(t)
	})
}

// Many hung objects, the default number of readers: a pass costs about two bounds (the flag set files are read before
// the flag files, each phase waits one bound for what hangs; an object that gets no reader within the bound is not
// started, and the rest of the pass is not made to wait for one again), not one bound for each object. The hung flag
// set file (a lane of its own, never served: left out at the first bound) and eight hung flag files hold the
// readers of their lanes: the other flag files are not started (`timeout`, the last good version stays) until the
// store ends the hung reads, then the next pass reads them.
func TestSource_Run_APassCostsAboutTwoBoundsWhateverHangs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const hungFiles = 12

		files := map[string]string{
			setsPrefix + "ok.yaml": setOK,
			"flags/ok.yaml":        flagFile(1),
		}

		var set strings.Builder

		_, _ = set.WriteString("apiKeys: [key-h]\nflags:\n")

		for i := range hungFiles {
			key := fmt.Sprintf("flags/h%02d.yaml", i)
			files[key] = flagFile(1)
			_, _ = set.WriteString("  - {key: " + key + "}\n")
		}

		files[setsPrefix+"many.yaml"] = set.String()
		files["hung/hung.yaml"] = setOnlyC

		store := newHangStore(files)
		store.hang("hung/hung.yaml", hangIgnore, setOnlyC)

		for i := range hungFiles {
			store.hang(fmt.Sprintf("flags/h%02d.yaml", i), hangIgnore, flagFile(1))
		}

		begin := time.Now()
		run := runHangWith(t, store, time.Time{}, fastPoll, 0, polling.SourceSpec{Connection: connSrc, Prefix: "hung/"})

		time.Sleep(2*fastBound - time.Nanosecond)
		synctest.Wait()

		// the hung flag set file was never served: at the bound it is left out of the pass like any other (an
		// unreadable file with no claims), and the lane of its source is not held for it any more
		early := run.drain()
		require.Len(t, early, 1, "only the hung flag set file before the second bound")

		assert.Equal(t, flagsource.KindUnreadable, early[0].Kind)
		assert.Equal(t, flagsource.ReasonTimeout, early[0].Reason)
		assert.Contains(t, early[0].Set.String(), "hung/hung.yaml")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, begin.Add(2*fastBound), time.Now())

		events := run.drain()
		ok, many := setOf(events, "ok.yaml"), setOf(events, "many.yaml")
		require.NotNil(t, ok)
		require.NotNil(t, many)
		assert.Equal(t, flagsource.KindUnreadable, ok.Kind)
		assert.Equal(t, flagsource.ReasonTimeout, ok.Reason, "not started: the readers are busy with slow reads")
		assert.Equal(t, 1, store.getsOf("flags/h00.yaml"), "a read was started for the object")
		assert.Equal(t, 1, store.getsOf("flags/h07.yaml"))
		assert.Zero(t, store.getsOf("flags/h08.yaml"), "no reader came free: not started")
		assert.Zero(t, store.getsOf("flags/ok.yaml"))
		assert.Equal(t, 9, store.mostReadsAtOnce(), "eight readers of the lane of flagsets/, one of the lane of hung/")

		var hung []flagsource.Incomplete

		for _, pass := range run.ended {
			for _, inc := range pass.Incomplete {
				if strings.Contains(inc.Detail, "hung.yaml") {
					hung = append(hung, inc)
				}
			}
		}

		assert.Empty(t, hung, "a flag set file that was never served is a problem of its own, not an incomplete source")

		close(store.release)
		time.Sleep(2 * fastPoll)
		synctest.Wait()

		served := setOf(run.drain(), "ok.yaml")
		require.NotNil(t, served)
		assert.Equal(t, map[string]string{"flags/ok.yaml": flagFile(1)}, filesOf(served))

		run.stop(t)
	})
}
