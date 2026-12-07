package polling_test

import (
	"context"
	"fmt"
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

const startBound = time.Minute

// slowStore is a memory store whose requests take delay and note the deadline of their context; a request whose context
// ends first fails with the error of the context (a store that wraps nothing).
type slowStore struct {
	*memStore

	seen  []time.Time
	delay time.Duration
	smu   sync.Mutex
}

func (s *slowStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	err := s.take(ctx)
	if err != nil {
		return objectstore.Object{}, err
	}

	return s.memStore.Get(ctx, req)
}

func (s *slowStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	err := s.take(ctx)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	return s.memStore.List(ctx, req)
}

func (s *slowStore) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	err := s.take(ctx)
	if err != nil {
		return objectstore.ListEntry{}, err
	}

	return s.memStore.Head(ctx, key)
}

func (s *slowStore) setDelay(wait time.Duration) {
	s.smu.Lock()
	s.delay = wait
	s.smu.Unlock()
}

func (s *slowStore) deadlines() []time.Time {
	s.smu.Lock()
	defer s.smu.Unlock()

	return append([]time.Time(nil), s.seen...)
}

func (s *slowStore) take(ctx context.Context) error {
	deadline, _ := ctx.Deadline()

	s.smu.Lock()
	s.seen = append(s.seen, deadline)
	wait := s.delay
	s.smu.Unlock()

	if wait <= 0 {
		return nil
	}

	select {
	case <-time.After(wait):
		return nil
	case <-ctx.Done():
		return fmt.Errorf("request: %w", context.Cause(ctx))
	}
}

type startRun struct {
	src    *polling.Source
	out    chan flagsource.Event
	cancel context.CancelFunc
	done   chan error
}

// runWithDeadline runs the source on the slow stores with the start deadline of one bound from now.
func runWithDeadline(t *testing.T, stores map[string]*slowStore, specs []polling.SourceSpec) *startRun {
	t.Helper()

	backends := map[string]polling.Backend{}
	for name, store := range stores {
		backends[name] = polling.Backend{Store: store, Lister: store}
	}

	src, err := polling.New(&polling.Config{
		Backends: backends, Sources: specs, Concurrency: 2, DisableJitter: true, PollInterval: time.Hour,
		StartDeadline: time.Now().Add(startBound),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	run := &startRun{src: src, out: make(chan flagsource.Event, 4096), cancel: cancel, done: make(chan error, 1)}

	go func() { run.done <- src.Run(ctx, run.out) }()

	return run
}

func (r *startRun) drain() []flagsource.Event {
	var events []flagsource.Event

	for {
		select {
		case event := <-r.out:
			events = append(events, event)
		default:
			return events
		}
	}
}

func slowOf(files map[string]string) *slowStore { return &slowStore{memStore: newMemStore(files)} }

// A source whose request is still running at the start deadline is cut at exactly the deadline: it ends its pass with
// a per-source incomplete result, a timeout (never a stop), the source that answered before was applied, and the cut
// source is read again by its next pass, which carries no deadline.
func TestSource_Run_StartDeadlineCutsOnlyTheRequestsStillRunning(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		fast := slowOf(map[string]string{setsPrefix + "a.yaml": setA, fileA: flagFile(1)})
		hung := slowOf(map[string]string{setsPrefix + "b.yaml": setB, fileB: flagFile(2)})
		hung.setDelay(time.Hour)

		run := runWithDeadline(t, map[string]*slowStore{"a": fast, "b": hung}, []polling.SourceSpec{
			{Connection: "a", Prefix: setsPrefix}, {Connection: "b", Prefix: setsPrefix},
		})

		synctest.Wait()

		var sets int

		for _, event := range run.drain() {
			if event.Kind == flagsource.KindSet {
				sets++
			}
		}

		assert.Equal(t, 1, sets, "the source that answered is applied before the deadline")

		time.Sleep(startBound - time.Nanosecond)
		synctest.Wait()
		assert.Empty(t, run.drain(), "nothing is cut before the deadline")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		var incomplete []flagsource.Incomplete

		for _, event := range run.drain() {
			if event.Kind == flagsource.KindPass {
				incomplete = append(incomplete, event.Incomplete...)
			}
		}

		require.Len(t, incomplete, 1)
		assert.Equal(t, "b", incomplete[0].Scope.Connection)
		assert.Equal(t, flagsource.ReasonUnavailable, incomplete[0].Reason)
		assert.NotEmpty(t, incomplete[0].Detail)
		assert.Equal(t, begin.Add(startBound), time.Now())
		assert.Equal(t, begin.Add(startBound), hung.deadlines()[0])

		// the next pass of the cut source is not bound: it reads everything, slowly, and comes up
		hung.setDelay(startBound / 3)
		time.Sleep(2 * time.Hour)
		synctest.Wait()

		for _, deadline := range hung.deadlines()[1:] {
			assert.NotEqual(t, begin.Add(startBound), deadline, "no start deadline after the first pass")
		}

		later := 0

		for _, event := range run.drain() {
			if event.Kind == flagsource.KindSet {
				later++
			}
		}

		assert.Equal(t, 1, later, "the cut source came up by its next pass")

		run.cancel()
		require.NoError(t, <-run.done)
	})
}

// A stop during the first pass is a stop: the run returns at once, with no result for the source that hung.
func TestSource_Run_StopDuringTheFirstPassIsNoStartTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hung := slowOf(map[string]string{setsPrefix + "b.yaml": setB, fileB: flagFile(2)})
		hung.setDelay(time.Hour)

		run := runWithDeadline(t, map[string]*slowStore{"b": hung}, []polling.SourceSpec{
			{Connection: "b", Prefix: setsPrefix},
		})

		synctest.Wait()
		run.cancel()
		synctest.Wait()

		require.NoError(t, <-run.done)

		for _, event := range run.drain() {
			assert.Empty(t, event.Incomplete, "a stop gives no per-source result")
		}
	})
}
