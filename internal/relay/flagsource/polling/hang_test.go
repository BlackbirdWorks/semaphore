package polling_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const (
	// setBoth names two flag files; setOnlyC one, so that two flag sets of one source can be told apart.
	setBoth  = "apiKeys: [key-ab]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"
	setOnlyC = "apiKeys: [key-c]\nflags:\n  - {key: flags/c.yaml}\n"
	setSeg   = "apiKeys: [key-s]\nflags:\n  - {key: flags/a.yaml}\nsegments:\n  - {key: segs/s.yaml}\n"
	fileC    = "flags/c.yaml"
	fileSeg  = "segs/s.yaml"
	hangPoll = time.Minute
	// the bounds that the source documents: a quarter of the start deadline, and the poll interval up to 30 s.
	wantStartBound = startBound / 4
	wantReadBound  = 30 * time.Second
)

// hangMode is what a read of a key does.
type hangMode int

const (
	// hangHonour blocks until its context ends, as a store must.
	hangHonour hangMode = iota + 1
	// hangIgnore blocks until released, ignores its context and then answers with the bytes it was given: a store that
	// returns an old version late.
	hangIgnore
)

// hangStore is a store whose reads of chosen keys hang.
type hangStore struct {
	*memStore

	modes   map[string]hangMode
	release chan struct{}
	stale   map[string][]byte
	hmu     sync.Mutex
}

func newHangStore(files map[string]string) *hangStore {
	return &hangStore{
		memStore: newMemStore(files), modes: map[string]hangMode{}, stale: map[string][]byte{},
		release: make(chan struct{}),
	}
}

func (h *hangStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	h.hmu.Lock()
	mode, stale := h.modes[req.Key], h.stale[req.Key]
	h.hmu.Unlock()

	switch mode {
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

// logBuf is a log sink that the readers and the test share.
type logBuf struct {
	buf bytes.Buffer
	mu  sync.Mutex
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

type hangRun struct {
	src    *polling.Source
	logs   *logBuf
	out    chan flagsource.Event
	cancel context.CancelFunc
	done   chan error
}

// runHang runs the source on the store; start is the start deadline (zero is none).
func runHang(t *testing.T, store *hangStore, start time.Time) *hangRun {
	t.Helper()

	logs := &logBuf{}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
		Sources:  []polling.SourceSpec{sourceSpec()}, Concurrency: 4, DisableJitter: true, PollInterval: hangPoll,
		StartDeadline: start, Logger: slog.New(slog.NewJSONHandler(logs, nil)),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	run := &hangRun{
		src:    src,
		logs:   logs,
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
			}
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
	for i := range events {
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

// Before the start deadline one flag file that hangs costs a quarter of the time left to it: the flag set is served
// with the files that were read, and another flag set of the source does not wait for the start deadline either.
func TestSource_Run_ColdStartAHangingFileIsCutAtItsBound(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		store := newHangStore(hangFiles())
		store.hang(fileB, hangHonour, "")

		run := runHang(t, store, begin.Add(startBound))

		synctest.Wait()
		assert.Empty(t, run.drain(), "nothing is sent while the read of b runs")

		time.Sleep(wantStartBound - time.Nanosecond)
		synctest.Wait()
		assert.Empty(t, run.drain(), "nothing is sent before the bound")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, begin.Add(wantStartBound), time.Now(), "served at the bound of the read, not at the deadline")

		events := run.drain()
		both, other := setOf(events, "ab.yaml"), setOf(events, "c.yaml")
		require.NotNil(t, both)
		require.NotNil(t, other)
		assert.Equal(t, map[string]string{fileA: flagFile(1)}, filesOf(both))
		require.Len(t, both.Failed, 1)
		assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: fileB}, both.Failed[0].Ref)
		assert.Equal(t, flagsource.ReasonTimeout, both.Failed[0].Reason)
		assert.Equal(t, 1, both.Failed[0].Position)
		assert.Equal(t, map[string]string{fileC: flagFile(3)}, filesOf(other))
		assert.Empty(t, other.Failed)
		assert.Len(t, run.logs.lines("reached its time bound"), 1)

		// the late file joins as a later event, by the next pass
		store.hang(fileB, 0, "")
		time.Sleep(hangPoll)
		synctest.Wait()

		evs := run.drain()
		later := setOf(evs, "ab.yaml")
		require.NotNil(t, later)
		assert.Equal(t, map[string]string{fileA: flagFile(1), fileB: flagFile(2)}, filesOf(later))
		assert.Empty(t, later.Failed)
		assert.Len(t, run.logs.lines("is read again"), 1)

		run.stop(t)
	})
}

// After the start the bound is the poll interval, at most 30 s: a file that hangs holds the pass for that long only,
// the change of the other file is applied in the same pass, and the file that answers again is applied by the next one.
func TestSource_Run_AfterTheStartAHangingFileIsCutAtItsBound(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		run := runHang(t, store, time.Time{})

		synctest.Wait()

		first := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, first)
		assert.Len(t, first.Files, 2)

		begin := time.Now()

		store.put(fileA, flagFile(10))
		store.put(fileB, flagFile(20))
		store.hang(fileB, hangHonour, "")

		time.Sleep(hangPoll + wantReadBound - time.Nanosecond)
		synctest.Wait()
		assert.Empty(t, run.drain(), "nothing is sent before the bound")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, begin.Add(hangPoll+wantReadBound), time.Now(), "the pass ended at the bound")

		cut := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, cut)
		assert.Equal(t, map[string]string{fileA: flagFile(10)}, filesOf(cut), "the change of a is applied in the pass")
		require.Len(t, cut.Failed, 1)
		assert.Equal(t, flagsource.ReasonTimeout, cut.Failed[0].Reason)
		assert.Len(t, run.logs.lines("reached its time bound"), 1)

		// a second pass that hangs again is no news
		time.Sleep(hangPoll + wantReadBound)
		synctest.Wait()
		assert.Len(t, run.logs.lines("reached its time bound"), 1)
		assert.Empty(t, run.logs.lines("is read again"))
		run.drain()

		store.hang(fileB, 0, "")
		time.Sleep(hangPoll + wantReadBound)
		synctest.Wait()

		back := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, back)
		assert.Equal(t, map[string]string{fileA: flagFile(10), fileB: flagFile(20)}, filesOf(back))
		assert.Empty(t, back.Failed)
		assert.Len(t, run.logs.lines("is read again"), 1)

		run.stop(t)
	})
}

// A store that ignores the cancellation and answers late with an old version never has that answer applied: the
// object is not read again while the abandoned read runs (one goroutine, not one for each pass), and the read after it
// gets the new version.
func TestSource_Run_ALateOldAnswerIsNeverApplied(t *testing.T) {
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

		assert.Equal(t, 2, store.getsOf(fileB), "the first read, and the one that hung: no more while it runs")

		for _, event := range run.drain() {
			assert.NotContains(t, filesOf(&event)[fileB], "{v: 2}")
		}

		store.hang(fileB, 0, "")
		close(store.release)
		synctest.Wait()
		assert.Empty(t, run.drain(), "the late answer is dropped")

		time.Sleep(hangPoll)
		synctest.Wait()

		back := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, back)
		assert.Equal(t, flagFile(20), filesOf(back)[fileB])
		assert.Empty(t, back.Failed)

		run.stop(t)
	})
}

// A segments file that hangs is a failed segments file, as a flag file is: the event names it with its kind and the
// reason, and the flag file of the same flag set is sent.
func TestSource_Run_ColdStartAHangingSegmentsFileIsAFailedFile(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		store := newHangStore(
			map[string]string{setsPrefix + "s.yaml": setSeg, fileA: flagFile(1), fileSeg: "segment: {}\n"},
		)
		store.hang(fileSeg, hangHonour, "")

		run := runHang(t, store, begin.Add(startBound))

		synctest.Wait()

		time.Sleep(wantStartBound)
		synctest.Wait()

		assert.Equal(t, begin.Add(wantStartBound), time.Now())

		event := setOf(run.drain(), "s.yaml")
		require.NotNil(t, event)
		assert.Equal(t, map[string]string{fileA: flagFile(1)}, filesOf(event))
		require.Len(t, event.Failed, 1)
		assert.Equal(t, flagsource.FileSegments, event.Failed[0].Kind)
		assert.Equal(t, flagsource.ReasonTimeout, event.Failed[0].Reason)

		run.stop(t)
	})
}
