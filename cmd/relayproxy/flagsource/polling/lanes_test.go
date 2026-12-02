package polling_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// lanesBound is how long a test waits for an event that must come: only the failure of a test ends in it.
const lanesBound = 10 * time.Second

var errHeld = errors.New("the request was held")

// gatedStore is a store whose requests can be held: while a gate is shut, the requests of the kinds it holds do not
// answer until the gate opens or the context of the request ends. It counts the requests, and the ones in flight now.
type gatedStore struct {
	*memStore

	// entered gets a token each time a request starts to wait at the gate.
	entered  chan struct{}
	hold     chan struct{}
	ops      map[string]bool
	slowBody []byte
	slowGate chan struct{}
	gmu      sync.Mutex
	inflight atomic.Int64
	peak     atomic.Int64
	requests atomic.Int64
	slowDone atomic.Bool
	// waited counts the requests that waited at the gate.
	waited atomic.Int64
}

func newGatedStore(files map[string]string) *gatedStore {
	return &gatedStore{memStore: newMemStore(files), entered: make(chan struct{}, 64)}
}

// hangOn shuts the gate for the kinds of request ("get", "list", "head").
func (g *gatedStore) hangOn(ops ...string) {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	g.hold, g.ops = make(chan struct{}), map[string]bool{}
	for _, op := range ops {
		g.ops[op] = true
	}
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

func (g *gatedStore) release() {
	g.gmu.Lock()
	defer g.gmu.Unlock()

	if g.slowGate != nil {
		close(g.slowGate)
		g.slowGate = nil
	}
}

// begin counts a request and waits at the gate; the returned function ends the request.
func (g *gatedStore) begin(ctx context.Context, op string) (func(), error) {
	g.requests.Add(1)

	now := g.inflight.Add(1)
	for peak := g.peak.Load(); now > peak && !g.peak.CompareAndSwap(peak, now); peak = g.peak.Load() {
	}

	finish := func() { g.inflight.Add(-1) }

	g.gmu.Lock()
	hold, held := g.hold, g.ops[op]
	g.gmu.Unlock()

	if hold == nil || !held {
		return finish, nil
	}

	g.waited.Add(1)
	g.entered <- struct{}{}

	select {
	case <-hold:
		return finish, nil
	case <-ctx.Done():
		finish()

		return func() {}, fmt.Errorf("%w: %w", errHeld, ctx.Err())
	}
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
	slow, gate := g.slowBody, g.slowGate
	g.gmu.Unlock()

	if gate != nil && bytes.Equal(obj.Bytes, slow) && g.slowDone.CompareAndSwap(false, true) {
		g.entered <- struct{}{}

		select {
		case <-gate:
		case <-ctx.Done():
			return objectstore.Object{}, &objectstore.FetchError{
				Err: fmt.Errorf("%w: %w", errHeld, ctx.Err()), Reason: objectstore.ReasonError, Retryable: true,
			}
		}
	}

	return obj, nil
}

// List implements objectstore.Lister.
func (g *gatedStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	finish, err := g.begin(ctx, "list")
	if err != nil {
		return objectstore.ListPage{}, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
	}

	defer finish()

	return g.memStore.List(ctx, req)
}

// Head implements objectstore.Lister.
func (g *gatedStore) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	finish, err := g.begin(ctx, "head")
	if err != nil {
		return objectstore.ListEntry{}, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
	}

	defer finish()

	return g.memStore.Head(ctx, key)
}

// laneRig is a running source with the events it sent.
type laneRig struct {
	src    *polling.Source
	out    chan flagsource.Event
	done   chan error
	cancel context.CancelFunc
	// seen are the Set events that were read while another one was waited for.
	seen []flagsource.Event
}

func startLanes(t *testing.T, stores map[string]*gatedStore, specs []polling.SourceSpec) *laneRig {
	t.Helper()

	backends := map[string]polling.Backend{}
	for name, store := range stores {
		backends[name] = polling.Backend{Store: store, Lister: store}
	}

	src, err := polling.New(&polling.Config{Backends: backends, Sources: specs, Concurrency: 2, DisableJitter: true})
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
	matches := func(ev *flagsource.Event) bool {
		return ev.Kind == flagsource.KindSet && ev.Set == set && len(ev.Files) == 1 && string(ev.Files[0].Bytes) == want
	}

	for i := range r.seen {
		if matches(&r.seen[i]) {
			r.seen = append(r.seen[:i], r.seen[i+1:]...)

			return
		}
	}

	for {
		select {
		case ev := <-r.out:
			if matches(&ev) {
				return
			}

			if ev.Kind == flagsource.KindSet {
				r.seen = append(r.seen, ev)
			}
		case <-timeout:
			require.FailNow(t, "the flag set was not delivered", "%s with the flag file of value %d", set, value)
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

func twoSources(t *testing.T) (*laneRig, *gatedStore, *gatedStore) {
	t.Helper()

	storeA := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	storeB := newGatedStore(map[string]string{fileB: flagFile(2), setsPrefix + "b.yaml": setB})
	rig := startLanes(t, map[string]*gatedStore{"a": storeA, "b": storeB}, []polling.SourceSpec{
		{Connection: "a", Prefix: setsPrefix}, {Connection: "b", Prefix: setsPrefix},
	})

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

			assert.Equal(t, int64(1), storeA.waited.Load(), "the hung source has one request that waits, never a second")
			assert.Equal(t, int64(1), storeA.inflight.Load())

			storeA.open()
			rig.awaitSet(t, refA, 9)
			rig.stop(t)
		})
	}
}

// A slow read of an older state that ends after a newer state of the same flag set file was sent never replaces it.
// Two sources look at the same flag set file here, so two passes read it at the same time.
func TestSource_Run_AStaleReadNeverOverwritesANewerState(t *testing.T) {
	t.Parallel()

	store := newGatedStore(map[string]string{fileA: flagFile(1), setsPrefix + "s.yaml": setA})
	rig := startLanes(t, map[string]*gatedStore{"a": store}, []polling.SourceSpec{
		{Connection: "a", Prefix: setsPrefix}, {Connection: "a", Key: setsPrefix + "s.yaml"},
	})
	set := flagsource.Ref{Connection: "a", Key: setsPrefix + "s.yaml"}

	rig.awaitSet(t, set, 1)

	// the first read of the second state is slow: it was read, and it arrives late
	store.slowRead(flagFile(2))
	store.put(fileA, flagFile(2))
	require.True(t, rig.src.Nudge())
	awaitEntered(t, store)
	rig.awaitSet(t, set, 2)

	// a third state is sent while that read is still waiting
	store.put(fileA, flagFile(3))
	require.True(t, rig.src.Nudge())
	rig.awaitSet(t, set, 3)

	store.release()
	require.NoError(t, rig.src.Refresh(t.Context()))

	for _, ev := range drainEvents(rig.out) {
		if ev.Kind == flagsource.KindSet && ev.Set == set {
			require.Len(t, ev.Files, 1)
			assert.Equal(t, flagFile(3), string(ev.Files[0].Bytes), "no event of the set tells an older state")
		}
	}

	rig.stop(t)
}

func drainEvents(out chan flagsource.Event) []flagsource.Event {
	var events []flagsource.Event

	for {
		select {
		case ev := <-out:
			events = append(events, ev)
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
}
