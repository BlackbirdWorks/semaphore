package polling_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// lanesBound is how long a test waits for an event that must come: only the failure of a test ends in it.
const lanesBound = 10 * time.Second

var errHeld = errors.New("the request was held")

// gatedStore is a store whose requests can be held: while a gate is shut, the requests of the kinds it holds do not
// answer until the gate opens or the context of the request ends. It counts the requests, and the ones in flight now.
type gatedStore struct {
	*memStore

	// panicValue is what a read that fails by a panic raises; nil is a string.
	panicValue any
	entered    chan struct{}
	// stopped gets a token when a held request ended because its context ended.
	stopped  chan struct{}
	hold     chan struct{}
	ops      map[string]bool
	slowGate chan struct{}
	// sawCancel is closed when a slow read that ignores its context saw the context end (see slowReadBlind).
	sawCancel chan struct{}
	slowBody  []byte
	// panicBody makes the store panic on a read that would answer with that body.
	panicBody []byte
	inflight  atomic.Int64
	// held is the number of requests that wait at the gate now.
	held     atomic.Int64
	requests atomic.Int64
	waited   atomic.Int64
	gmu      sync.Mutex
	slowDone atomic.Bool
	blind    bool
	// panicList makes every listing panic.
	panicList bool
}

// laneRig is a running source with the events it sent.
type laneRig struct {
	src    *polling.Source
	out    chan flagsource.Event
	done   chan error
	cancel context.CancelFunc
	// seen are the Set events that were read while another one was waited for.
	seen []flagsource.Event
	log  []string
}

func newGatedStore(files map[string]string) *gatedStore {
	return &gatedStore{memStore: newMemStore(files), entered: make(chan struct{}, 64), stopped: make(chan struct{}, 64)}
}

// Get implements objectstore.ObjectStore.
func (g *gatedStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	finish, err := g.begin(ctx, "get")
	if err != nil {
		return objectstore.Object{}, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
	}

	defer finish()

	obj, err := g.memStore.Get(ctx, req)
	if err != nil {
		return obj, err
	}

	g.gmu.Lock()
	slow, gate, blind, saw, boom := g.slowBody, g.slowGate, g.blind, g.sawCancel, g.panicBody
	value := g.panicValue
	g.gmu.Unlock()

	if boom != nil && bytes.Equal(obj.Bytes, boom) {
		if value != nil {
			panic(value)
		}

		panic("the store panics on this object")
	}

	if gate != nil && bytes.Equal(obj.Bytes, slow) && g.slowDone.CompareAndSwap(false, true) {
		g.entered <- struct{}{}

		select {
		case <-gate:
		case <-ctx.Done():
			if blind {
				// a client that does not stop for its context: it answers late, when the gate opens
				close(saw)
				<-gate

				return obj, nil
			}

			return objectstore.Object{}, &objectstore.FetchError{
				Err: fmt.Errorf("%w: %w", errHeld, ctx.Err()), Reason: objectstore.ReasonError, Retryable: true,
			}
		}
	}

	return obj, nil
}

// List implements objectstore.Lister.
func (g *gatedStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	kind := "list"

	g.gmu.Lock()
	if g.ops["list:"+req.Prefix] {
		// the gate holds the listings of this prefix only
		kind = "list:" + req.Prefix
	}
	g.gmu.Unlock()

	finish, err := g.begin(ctx, kind)
	if err != nil {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err:       err,
			Reason:    objectstore.ReasonError,
			Retryable: true,
		}
	}

	defer finish()

	g.gmu.Lock()
	boom := g.panicList
	g.gmu.Unlock()

	if boom {
		panic("the store panics on a listing")
	}

	return g.memStore.List(ctx, req)
}

// Head implements objectstore.Lister.
func (g *gatedStore) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	finish, err := g.begin(ctx, "head")
	if err != nil {
		return objectstore.ListEntry{}, &objectstore.FetchError{
			Err:       err,
			Reason:    objectstore.ReasonError,
			Retryable: true,
		}
	}

	defer finish()

	return g.memStore.Head(ctx, key)
}

// hangOn shuts the gate for the kinds of request ("get", "list", "head", or "list:<prefix>" for the listings of one
// prefix).
func (g *gatedStore) hangOn(ops ...string) {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	g.hold, g.ops = make(chan struct{}), map[string]bool{}
	for _, op := range ops {
		g.ops[op] = true
	}
}

// panicOnBody makes every read that would answer with body panic; an empty body stops that.
func (g *gatedStore) panicOnBody(body string) {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	g.panicBody = nil
	if body != "" {
		g.panicBody = []byte(body)
	}
}

// panicWith sets the value that the failing reads raise.
func (g *gatedStore) panicWith(value any) {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	g.panicValue = value
}

// panicOnList makes every listing panic (or stops that).
func (g *gatedStore) panicOnList(on bool) {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	g.panicList = on
}

// open lets the held requests go, and holds none again.
func (g *gatedStore) open() {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	if g.hold != nil {
		close(g.hold)
	}

	g.hold, g.ops = nil, nil
}

// slowRead makes the first read that answers with this body wait, after it read it, until open is called: a response
// that was read long ago and arrives late.
func (g *gatedStore) slowRead(body string) {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	g.slowBody, g.slowGate = []byte(body), make(chan struct{})
	g.slowDone.Store(false)
}

// slowReadBlind is slowRead for a read that does not stop when its context ends: sawCancel is closed when it saw the
// end, and the read still waits for release.
func (g *gatedStore) slowReadBlind(body string) {
	g.slowRead(body)

	g.gmu.Lock()
	defer g.gmu.Unlock()

	g.blind, g.sawCancel = true, make(chan struct{})
}

func (g *gatedStore) release() {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	if g.slowGate != nil {
		close(g.slowGate)
		g.slowGate = nil
	}
}

// begin counts a request and waits at the gate; the returned function ends the request.
func (g *gatedStore) begin(ctx context.Context, kind string) (func(), error) {
	g.requests.Add(1)

	g.inflight.Add(1)

	finish := func() { g.inflight.Add(-1) }

	g.gmu.Lock()
	hold, held := g.hold, g.ops[kind]
	g.gmu.Unlock()

	if hold == nil || !held {
		return finish, nil
	}

	g.waited.Add(1)
	g.held.Add(1)

	g.entered <- struct{}{}

	select {
	case <-hold:
		g.held.Add(-1)

		return finish, nil
	case <-ctx.Done():
		g.held.Add(-1)
		finish()

		g.stopped <- struct{}{}

		return func() {}, fmt.Errorf("%w: %w", errHeld, ctx.Err())
	}
}

func startLanes(t *testing.T, stores map[string]*gatedStore, specs []polling.SourceSpec) *laneRig {
	t.Helper()

	return startLanesLogged(t, stores, specs, nil)
}

// startLanesLogged is startLanes with the logger of the source.
func startLanesLogged(
	t *testing.T,
	stores map[string]*gatedStore,
	specs []polling.SourceSpec,
	logger *slog.Logger,
) *laneRig {
	t.Helper()

	backends := map[string]polling.Backend{}
	for name, store := range stores {
		backends[name] = polling.Backend{Store: store, Lister: store}
	}

	// the gated stores hold a request for as long as a test needs, hours of the fake clock: the pass bound is far beyond
	src, err := polling.New(&polling.Config{Backends: backends, Sources: specs, Concurrency: 2, DisableJitter: true,
		PassTimeout: 24 * 365 * time.Hour, Logger: logger})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	rig := &laneRig{src: src, out: make(chan flagsource.Event, 4096), done: make(chan error, 1), cancel: cancel}

	go func() { rig.done <- src.Run(ctx, rig.out) }()

	t.Cleanup(cancel)

	return rig
}

// awaitSet reads events until the flag set file is sent with the flag file of the value.
func (r *laneRig) awaitSet(t *testing.T, set flagsource.Ref, value int) {
	t.Helper()

	want := flagFile(value)
	timeout := time.After(lanesBound)
	matches := func(event *flagsource.Event) bool {
		return event.Kind == flagsource.KindSet && event.Set == set && len(event.Files) == 1 &&
			string(event.Files[0].Bytes) == want
	}

	for i := range r.seen {
		if matches(&r.seen[i]) {
			r.seen = append(r.seen[:i], r.seen[i+1:]...)

			return
		}
	}

	for {
		select {
		case event := <-r.out:
			if matches(&event) {
				return
			}

			r.log = append(r.log, fmt.Sprintf("%d %s %d", event.Kind, event.Set, len(event.Files)))

			if event.Kind == flagsource.KindSet {
				r.seen = append(r.seen, event)
			}
		case <-timeout:
			require.FailNow(
				t,
				"the flag set was not delivered",
				"%s with the flag file of value %d; seen %d, log %v, stats %+v",
				set,
				value,
				len(r.seen),
				r.log,
				r.src.Stats(),
			)
		}
	}
}

func awaitEntered(t *testing.T, store *gatedStore) {
	t.Helper()

	select {
	case <-store.entered:
	case <-time.After(lanesBound):
		require.FailNow(t, "the request did not reach the store")
	}
}

func (r *laneRig) stop(t *testing.T) {
	t.Helper()

	r.cancel()

	select {
	case err := <-r.done:
		require.NoError(t, err)
	case <-time.After(lanesBound):
		require.FailNow(t, "Run did not end with its context")
	}
}

func scopeA() flagsource.Scope { return flagsource.Scope{Connection: "a", Prefix: setsPrefix} }

func scopeB() flagsource.Scope { return flagsource.Scope{Connection: "b", Prefix: setsPrefix} }

func statsOf(stats *flagsource.Stats) map[string]flagsource.SourceStats {
	out := map[string]flagsource.SourceStats{}
	for _, one := range stats.Sources {
		out[one.Source] = one
	}

	return out
}

func twoSources(t *testing.T) (*laneRig, *gatedStore, *gatedStore) {
	t.Helper()

	return twoSourcesLogged(t, nil)
}

// twoSourcesLogged is twoSources with the logger of the source.
func twoSourcesLogged(t *testing.T, logger *slog.Logger) (*laneRig, *gatedStore, *gatedStore) {
	t.Helper()

	storeA := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	storeB := newGatedStore(map[string]string{fileB: flagFile(2), setsPrefix + "b.yaml": setB})
	rig := startLanesLogged(t, map[string]*gatedStore{"a": storeA, "b": storeB}, []polling.SourceSpec{
		{Connection: "a", Prefix: setsPrefix}, {Connection: "b", Prefix: setsPrefix},
	}, logger)

	rig.awaitSet(t, flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}, 1)
	rig.awaitSet(t, flagsource.Ref{Connection: "b", Key: setsPrefix + "b.yaml"}, 2)

	return rig, storeA, storeB
}

// A source that hangs, on a read or on its listing, holds none of the other sources: their changes are sent at their
// own pass while the request of the hung one is still waiting, pass after pass, and the hung source makes no second
// request. When it answers it follows.
func TestSource_Run_AHungSourceDoesNotHoldTheOthers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		hang string
	}{
		{name: "a read that hangs", hang: "get"},
		{name: "a listing that hangs", hang: "list"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, storeA, storeB := twoSources(t)
			refA := flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}
			refB := flagsource.Ref{Connection: "b", Key: setsPrefix + "b.yaml"}

			storeA.hangOn(tt.hang)
			storeA.put(fileA, flagFile(9))

			require.True(t, rig.src.Nudge())
			awaitEntered(t, storeA)

			// the first change of the healthy source, with the request of the other one in flight
			storeB.put(fileB, flagFile(3))
			require.True(t, rig.src.Nudge())
			rig.awaitSet(t, refB, 3)

			// the next passes of the healthy source: each change at its own pass
			for value := 4; value <= 5; value++ {
				storeB.put(fileB, flagFile(value))
				require.True(t, rig.src.Nudge())
				rig.awaitSet(t, refB, value)
			}

			assert.Equal(
				t,
				int64(1),
				storeA.waited.Load(),
				"the hung source has one request that waits, never a second",
			)
			assert.Equal(t, int64(1), storeA.inflight.Load())

			snapshot := rig.src.Stats()
			stats := statsOf(&snapshot)
			assert.True(t, stats[scopeA().String()].Running, "the status shows the pass that does not end")
			assert.False(t, stats[scopeA().String()].RunningSince.IsZero())
			assert.Equal(
				t,
				uint64(2),
				stats[scopeA().String()].Attempts,
				"one pass before the hang, one that waits: no pile",
			)
			assert.GreaterOrEqual(t, stats[scopeB().String()].Attempts, uint64(4), "the others keep their passes")

			storeA.open()
			rig.awaitSet(t, refA, 9)
			rig.stop(t)
		})
	}
}

// A flag set file that two sources contain has one lane, and one pass of it at a time: a slow read of an older state
// ends
// before the pass that reads the newer one starts, so the states reach the consumer in the order they were read and an
// older one never replaces a newer one. The file is sent once for each state, not once by each source.
func TestSource_Run_StatesOfAFlagSetFileComeInOrder(t *testing.T) {
	t.Parallel()

	store := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "s.yaml": setA})
	rig := startLanes(t, map[string]*gatedStore{"a": store}, []polling.SourceSpec{
		{Connection: "a", Prefix: setsPrefix}, {Connection: "a", Key: setsPrefix + "s.yaml"},
	})
	set := flagsource.Ref{Connection: "a", Key: setsPrefix + "s.yaml"}

	rig.awaitSet(t, set, 1)

	// the read of the second state is slow: it was read, and it arrives late; the third state exists meanwhile
	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)

	store.put(fileA, flagFile(3))
	require.True(t, rig.src.Nudge())

	store.release()

	var states []string

	deadline := time.NewTimer(lanesBound)
	defer deadline.Stop()

	for len(states) < 2 {
		select {
		case event := <-rig.out:
			if event.Kind == flagsource.KindSet && event.Set == set {
				states = append(states, string(event.Files[0].Bytes))
			}
		case <-deadline.C:
			require.FailNow(t, "the states did not arrive", "%d of 2", len(states))
		}
	}

	require.NoError(t, rig.src.Refresh(t.Context()))

	assert.Equal(t, []string{flagFile(2), flagFile(3)}, states, "the older state first, the newer one last")

	for _, event := range drainEvents(rig.out) {
		assert.NotEqual(t, flagsource.KindSet, event.Kind, "a state that was sent is not sent again by another source")
	}

	rig.stop(t)
}

func drainEvents(out chan flagsource.Event) []flagsource.Event {
	var events []flagsource.Event

	for {
		select {
		case event := <-out:
			events = append(events, event)
		default:
			return events
		}
	}
}

// A context that ends while a request hangs ends the request and Run at once: no request is left in flight.
func TestSource_Run_ShutdownEndsAHungRead(t *testing.T) {
	t.Parallel()

	rig, storeA, _ := twoSources(t)

	storeA.hangOn("get")
	storeA.put(fileA, flagFile(9))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, storeA)

	assert.Equal(t, int64(1), storeA.inflight.Load())

	rig.stop(t)

	assert.Equal(t, int64(0), storeA.inflight.Load(), "no request is left")
	assert.Zero(t, rig.src.Stats().Running, "no pass is left")
	assert.Empty(t, rig.src.Stats().Sources)
}

// A start whose first look at one source never ends: the pass of the others says that the place is not listed yet, so
// that the flag data waits for it like for a source that failed, and removes nothing.
func TestSource_Run_AFirstLookThatHangsIsIncomplete(t *testing.T) {
	t.Parallel()

	storeA := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	storeB := newGatedStore(map[string]string{fileB: flagFile(2), setsPrefix + "b.yaml": setB})

	storeA.hangOn("list")

	rig := startLanes(t, map[string]*gatedStore{"a": storeA, "b": storeB}, []polling.SourceSpec{
		{Connection: "a", Prefix: setsPrefix}, {Connection: "b", Prefix: setsPrefix},
	})

	refB := flagsource.Ref{Connection: "b", Key: setsPrefix + "b.yaml"}
	rig.awaitSet(t, refB, 2)

	end := rig.awaitPass(t)
	assert.Equal(t, []flagsource.Ref{refB}, end.Present)
	require.Len(t, end.Incomplete, 1)
	assert.Equal(t, scopeA(), end.Incomplete[0].Scope)

	rig.stop(t)
}

// A source whose listing fails keeps its flag sets: nothing of it is gone, and its place is reported incomplete, while
// the others go on. A source that is taken out of the sources sends its flag sets as gone.
func TestSource_Run_AFailedListingRemovesNothing(t *testing.T) {
	t.Parallel()

	rig, storeA, storeB := twoSources(t)
	refA := flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}
	refB := flagsource.Ref{Connection: "b", Key: setsPrefix + "b.yaml"}

	storeA.mu.Lock()
	storeA.failList, storeA.failErr = true, errDown
	storeA.mu.Unlock()

	storeB.put(fileB, flagFile(3))
	require.Error(t, rig.src.Refresh(t.Context()), "the pass of the source that cannot be listed failed")
	rig.awaitSet(t, refB, 3)

	// the next pass of the others comes after the failure was noted
	require.Error(t, rig.src.Refresh(t.Context()))

	end := rig.awaitPass(t)
	assert.Contains(t, end.Present, refA, "the flag set of the place that cannot be listed is not removed")
	require.Len(t, end.Incomplete, 1)
	assert.Equal(t, scopeA(), end.Incomplete[0].Scope)

	storeA.mu.Lock()
	storeA.failList = false
	storeA.mu.Unlock()

	changed, err := rig.src.SetSources([]polling.SourceSpec{scopeBSpec()})
	require.NoError(t, err)
	require.True(t, changed)

	assert.Equal(t, flagsource.KindGone, rig.awaitKind(t, flagsource.KindGone).Kind)

	end = rig.awaitPass(t)
	assert.Equal(t, []flagsource.Ref{refB}, end.Present)
	assert.Empty(t, end.Incomplete)

	rig.stop(t)
}

func scopeBSpec() polling.SourceSpec { return polling.SourceSpec{Connection: "b", Prefix: setsPrefix} }

// awaitKind reads events until one of the kind.
func (r *laneRig) awaitKind(t *testing.T, kind flagsource.Kind) flagsource.Event {
	t.Helper()

	timeout := time.After(lanesBound)

	for {
		select {
		case event := <-r.out:
			if event.Kind == kind {
				return event
			}
		case <-timeout:
			require.FailNow(t, "no event of the kind came", "%d", kind)
		}
	}
}

// awaitPass reads events until the end of a pass, and returns it: the last one that is there.
func (r *laneRig) awaitPass(t *testing.T) flagsource.Event {
	t.Helper()

	end := r.awaitKind(t, flagsource.KindPass)

	for {
		select {
		case event := <-r.out:
			if event.Kind == flagsource.KindPass {
				end = event
			}
		default:
			return end
		}
	}
}
