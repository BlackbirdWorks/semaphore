package flagdata_test

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// startBound is the start bound of the tests below.
const (
	startBound = time.Minute
	nameTeamB  = "team-b"
)

const (
	kindList = "list"
	kindGet  = "get"
)

// heldStore is a bucket whose listing of a prefix can be held, and made to fail.
type heldStore struct {
	*chainStore

	holds map[string]chan struct{}
	// seen are the deadlines of the contexts of the requests, in order, with the kind of request (list or get); delay
	// is how long each request takes
	seen  []seenRequest
	delay atomic.Int64
	down  atomic.Bool
	mu    sync.Mutex
}

// seenRequest is the deadline of the context of one request and what the request was.
type seenRequest struct {
	deadline time.Time
	kind     string
}

// startRig is a change source with a lane for each place, and a consumer that runs on what the lanes send, both on the
// fake clock of a synctest bubble.
type startRig struct {
	src    *polling.Source
	cons   *flagdata.Consumer
	rec    *recorder
	logs   *syncLogs
	cancel context.CancelFunc
	// written are the generations that the consumer handed to the cache directory.
	written []*flagdata.Generation
	wg      sync.WaitGroup
	wmu     sync.Mutex
	// startFailed counts the calls of OnStartFailed.
	startFailed atomic.Int32
}

// syncLogs is a log that the goroutines of a rig write to.
type syncLogs struct {
	sb strings.Builder
	mu sync.Mutex
}

func newHeldStore(files map[string]string) *heldStore {
	return &heldStore{chainStore: newChainStore(files), holds: map[string]chan struct{}{}}
}

func (h *heldStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	err := h.observe(ctx, kindGet)
	if err != nil {
		return objectstore.Object{}, err
	}

	return h.chainStore.Get(ctx, req)
}

func (h *heldStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	err := h.observe(ctx, kindList)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	h.mu.Lock()
	gate := h.holds[req.Prefix]
	h.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return objectstore.ListPage{}, &objectstore.FetchError{
				Err: objectstore.ErrNotFound, Reason: textDown, Retryable: true,
			}
		}
	}

	if h.down.Load() {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err: objectstore.ErrNotFound, Reason: textDown, Retryable: true,
		}
	}

	return h.chainStore.List(ctx, req)
}

// hold makes the listing of the prefix wait until the returned function is called.
func (h *heldStore) hold(prefix string) func() {
	gate := make(chan struct{})

	h.mu.Lock()
	h.holds[prefix] = gate
	h.mu.Unlock()

	return sync.OnceFunc(func() { close(gate) })
}

// observe notes the deadline of the context of a request (the zero time for none) and takes the delay of the store; a
// request whose context ends first fails like a store that is down.
func (h *heldStore) observe(ctx context.Context, kind string) error {
	deadline, _ := ctx.Deadline()

	h.mu.Lock()
	h.seen = append(h.seen, seenRequest{deadline: deadline, kind: kind})
	h.mu.Unlock()

	wait := time.Duration(h.delay.Load())
	if wait <= 0 {
		return nil
	}

	select {
	case <-time.After(wait):
		return nil
	case <-ctx.Done():
		return &objectstore.FetchError{Err: ctx.Err(), Reason: textDown, Retryable: true}
	}
}

// requests are the requests so far, with the deadline that each carried.
func (h *heldStore) requests() []seenRequest {
	h.mu.Lock()
	defer h.mu.Unlock()

	return slices.Clone(h.seen)
}

func (l *syncLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.sb.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (l *syncLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.sb.String()
}

func placeOf(conn, prefix string) polling.SourceSpec {
	return polling.SourceSpec{Connection: conn, Prefix: prefix}
}

func scopeOfPlace(spec polling.SourceSpec) flagsource.Scope {
	return flagsource.Scope{Connection: spec.Connection, Prefix: spec.Prefix}
}

// startUp runs the source and the consumer. The places are listed in the order of the bootstrap file.
func startUp(
	t *testing.T, stores map[string]*heldStore, specs []polling.SourceSpec, restored ...*flagdata.Restored,
) *startRig {
	t.Helper()

	expected := make([]flagsource.Scope, 0, len(specs))
	for _, spec := range specs {
		expected = append(expected, scopeOfPlace(spec))
	}

	return startExpecting(t, stores, specs, expected, restored...)
}

// startHung runs the source and the consumer over one place whose store never answers. Without expectSource the
// consumer waits for no place, as with a flags block alone.
func startHung(t *testing.T, store *heldStore, expectSource bool, restored []*flagdata.Restored) *startRig {
	t.Helper()

	spec := placeOf(connA, dirSets)

	var expected []flagsource.Scope
	if expectSource {
		expected = []flagsource.Scope{scopeOfPlace(spec)}
	}

	return startExpecting(t, map[string]*heldStore{connA: store}, []polling.SourceSpec{spec}, expected, restored...)
}

// startExpecting is [startUp] with the places that the consumer waits for given.
func startExpecting(
	t *testing.T, stores map[string]*heldStore, specs []polling.SourceSpec, expected []flagsource.Scope,
	restored ...*flagdata.Restored,
) *startRig {
	t.Helper()

	// the one start deadline of the relay: the consumer and the first pass of every source share it
	deadline := time.Now().Add(startBound)

	backends := map[string]polling.Backend{}
	for name, store := range stores {
		backends[name] = polling.Backend{Store: store, Lister: store}
	}

	src, err := polling.New(&polling.Config{
		Backends:      backends,
		Sources:       specs,
		Concurrency:   2,
		DisableJitter: true,
		PollInterval:  24 * time.Hour,
		StartDeadline: deadline,
	})
	require.NoError(t, err)

	logs := &syncLogs{}
	rec := &recorder{}
	rig := &startRig{}
	cons := flagdata.New(&flagdata.Config{
		Applier: rec, Expected: expected, StartDeadline: deadline, Logger: slog.New(slog.NewJSONHandler(logs, nil)),
		OnStartFailed: func(context.Context, error) { rig.startFailed.Add(1) },
		OnGeneration: func(gen *flagdata.Generation) {
			rig.wmu.Lock()
			defer rig.wmu.Unlock()

			rig.written = append(rig.written, gen)
		},
	})

	for _, state := range restored {
		cons.Seed(state)
	}

	ctx, cancel := context.WithCancel(t.Context())
	rig.src, rig.cons, rig.rec, rig.logs, rig.cancel = src, cons, rec, logs, cancel
	events := make(chan flagsource.Event)

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	rig.wg.Go(func() { _ = cons.Run(ctx, events) })
	//nolint:errcheck // test checks concurrency or faults; return error not under test
	rig.wg.Go(func() { _ = src.Run(ctx, events) })

	synctest.Wait()

	return rig
}

// stop ends the run and waits for it: the bubble fails the test for a goroutine that is left.
func (r *startRig) stop() {
	r.cancel()
	r.wg.Wait()
}

// served is the flag sets of the last generation that the applier got, with the flag files of each.
func (r *startRig) served(t *testing.T) []string {
	t.Helper()

	return namesOf(t, r.rec.all())
}

func namesOf(t *testing.T, all []*flagruntime.Content) []string {
	t.Helper()

	return slices.Collect(maps.Keys(owners(t, &recorder{contents: all})))
}

func teamIn(name, key, flagKey string, value int) map[string]string {
	return teamFiles(name, key, flagKey, value)
}

// Two sources, one of which never answers: the flag sets of the other are served at once, the relay is not ready, and
// the one that has not answered is named. When the start bound passes the relay is ready and the source stays a
// problem; when it answers its flag sets appear, with no restart, and the problem goes.
func TestStartup_OneSourceHangs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		releaseB := storeB.hold(dirSets)
		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs)

		status := rig.cons.Status()
		assert.False(t, status.Ready, "not ready: the first pull is not complete")
		assert.Equal(t, 1, status.FlagSets, "the flag set of the source that answered is served at once")
		assert.Equal(t, uint64(1), status.Generation)
		assert.Equal(t, []string{scopeOfPlace(specs[1]).String()}, status.Waiting)
		require.Len(t, status.Incomplete, 1)
		assert.Equal(t, scopeOfPlace(specs[1]).String(), status.Incomplete[0].Source)
		assert.False(t, status.StartTimedOut)
		assert.Equal(t, []string{nameTeam}, rig.served(t))

		// the bound passes: not ready, the start fails, the source that has not answered is a problem, the log says it once
		time.Sleep(startBound)
		synctest.Wait()

		status = rig.cons.Status()
		assert.False(t, status.Ready)
		assert.Equal(t, int32(1), rig.startFailed.Load())
		assert.True(t, status.StartTimedOut, "the start deadline passed")
		assert.Equal(t, 1, status.FlagSets)
		assert.Equal(t, uint64(1), status.Generation, "the bound makes no generation")
		require.Len(t, status.Incomplete, 1)
		assert.Equal(t, scopeOfPlace(specs[1]).String(), status.Incomplete[0].Source)
		assert.Equal(t, 1, strings.Count(rig.logs.String(), "the start timeout is over"))

		select {
		case <-rig.cons.Ready():
			assert.Fail(t, "the ready channel is closed")
		default:
		}

		// the request that the start bound cut is an error; the source answers at its next poll: its flag set appears, and
		// the problem is gone
		releaseB()
		time.Sleep(24 * time.Hour)
		synctest.Wait()

		status = rig.cons.Status()
		assert.True(t, status.Ready)
		assert.True(t, status.StartTimedOut, "sticky: the start deadline passed in this process")
		assert.Empty(t, status.Incomplete)
		assert.Empty(t, status.Waiting)
		assert.Equal(t, 2, status.FlagSets)
		assert.Equal(t, uint64(2), status.Generation)
		assert.ElementsMatch(t, []string{nameTeam, nameTeamB}, rig.served(t))

		rig.stop()
	})
}

// Every source answers: the relay is ready as soon as the last first pass is complete, and the start bound is never
// reached (no time passes in the test).
func TestStartup_AllSourcesAnswerIsReadyAtOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		start := time.Now()
		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs)

		status := rig.cons.Status()
		assert.True(t, status.Ready)
		assert.False(t, status.StartTimedOut)
		assert.Empty(t, status.Waiting)
		assert.Empty(t, status.Incomplete)
		assert.Equal(t, 2, status.FlagSets)
		assert.Zero(t, time.Since(start), "no wait for the bound")
		assert.ElementsMatch(t, []string{nameTeam, nameTeamB}, rig.served(t))
		assert.NotContains(t, rig.logs.String(), "the start timeout is over")

		rig.stop()
	})
}

// A source whose first pass fails has reported but was never read: the relay is not ready, the failed source is a
// problem, the flag set of the other source is served, and the relay is ready when a later pass reads the failed one.
func TestStartup_FailedFirstPassIsReported(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		storeB.down.Store(true)

		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		start := time.Now()
		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs)

		status := rig.cons.Status()
		assert.False(t, status.Ready, "a source that was never read keeps the relay not ready")
		assert.Zero(t, time.Since(start))
		assert.False(t, status.StartTimedOut)
		assert.Empty(t, status.Waiting)
		assert.Equal(t, 1, status.FlagSets)
		require.Len(t, status.Incomplete, 1)
		assert.Equal(t, scopeOfPlace(specs[1]).String(), status.Incomplete[0].Source)
		assert.Equal(t, "unavailable", status.Incomplete[0].Reason)

		storeB.down.Store(false)
		time.Sleep(time.Hour)
		synctest.Wait()

		status = rig.cons.Status()
		assert.True(t, status.Ready, "every source was read once")
		assert.Empty(t, status.Incomplete)
		assert.Equal(t, 2, status.FlagSets)

		rig.stop()
	})
}

// A source with no files has reported, and a relay with no source at all is ready and empty.
func TestStartup_NothingToServe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		files map[string]string
		specs []polling.SourceSpec
	}{
		{
			name:  "a source with zero files",
			files: map[string]string{},
			specs: []polling.SourceSpec{placeOf(connA, dirSets)},
		},
		{name: "no source"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				stores := map[string]*heldStore{}
				if tt.files != nil {
					stores[connA] = newHeldStore(tt.files)
				}

				rig := startUp(t, stores, tt.specs)

				status := rig.cons.Status()
				assert.True(t, status.Ready)
				assert.Equal(t, 0, status.FlagSets)
				assert.Equal(t, uint64(1), status.Generation, "an empty generation is served")
				assert.Empty(t, status.Waiting)
				assert.Empty(t, status.Incomplete)

				rig.stop()
			})
		})
	}
}

// A source that is added after the start (a reload of the bootstrap file) is loading until its first pass: readiness
// does not go back, the new source is named as a problem, and it clears when the source answers.
func TestStartup_SourceAddedAfterStart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		specs := []polling.SourceSpec{placeOf(connA, dirSets)}

		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs)
		require.True(t, rig.cons.Status().Ready)

		releaseB := storeB.hold(dirSets)
		added := placeOf(connB, dirSets)

		changed, err := rig.src.SetSources([]polling.SourceSpec{specs[0], added})
		require.NoError(t, err)
		require.True(t, changed)
		synctest.Wait()

		status := rig.cons.Status()
		assert.True(t, status.Ready, "ready stays ready")
		assert.False(t, status.StartTimedOut)
		assert.Equal(t, []string{scopeOfPlace(added).String()}, status.Waiting)
		require.Len(t, status.Incomplete, 1)
		assert.Equal(t, scopeOfPlace(added).String(), status.Incomplete[0].Source)
		assert.Equal(t, 1, status.FlagSets)

		releaseB()
		synctest.Wait()

		status = rig.cons.Status()
		assert.True(t, status.Ready)
		assert.Empty(t, status.Waiting)
		assert.Empty(t, status.Incomplete)
		assert.Equal(t, 2, status.FlagSets)

		rig.stop()
	})
}

// Cancelling the run while the start waits ends it with no goroutine left (the bubble fails the test for one) and
// leaves the relay as it was: not ready.
func TestStartup_CancelDuringTheWait(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		storeB.hold(dirSets)

		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}
		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs)

		rig.stop()

		status := rig.cons.Status()
		assert.False(t, status.Ready)
		assert.False(t, status.StartTimedOut)
		assert.Equal(t, 1, status.FlagSets)
	})
}

// A flag set file that two sources can name, because the prefix of one is inside the prefix of the other, is served
// from the earlier source only: while the earlier source has not looked, the later source does not serve it, and it is
// never served by one and then by the other.
func TestStartup_FileOfAnEarlierSourceIsNotServedByALaterOne(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		shared := newHeldStore(merged(
			map[string]string{
				"sets/team/team-x.yaml": "apiKeys: [key-x]\nflags:\n  - {key: flags/x.yaml}\n",
				"flags/x.yaml":          flagFile(1),
			},
			map[string]string{
				"sets/other.yaml": "apiKeys: [key-o]\nflags:\n  - {key: flags/o.yaml}\n",
				"flags/o.yaml":    flagFile(2),
			},
		))
		releaseEarlier := shared.hold("sets/")

		specs := []polling.SourceSpec{placeOf(connA, "sets/"), placeOf(connA, "sets/team/")}
		rig := startUp(t, map[string]*heldStore{connA: shared}, specs)

		// the later source looked: the file is in its place too, and it does not serve it
		status := rig.cons.Status()
		assert.False(t, status.Ready)
		assert.Equal(t, 0, status.FlagSets)
		assert.Equal(t, []string{scopeOfPlace(specs[0]).String()}, status.Waiting)

		time.Sleep(startBound)
		synctest.Wait()

		status = rig.cons.Status()
		assert.False(t, status.Ready, "the bound passed: the earlier source was never read")
		assert.Equal(t, 0, status.FlagSets, "the file is still the earlier source's: nobody else serves it")

		releaseEarlier()
		time.Sleep(24 * time.Hour) // the cut request is looked at again at the next poll
		synctest.Wait()

		status = rig.cons.Status()
		assert.True(t, status.Ready)
		assert.Equal(t, 2, status.FlagSets)
		assert.Empty(t, status.Invalid)

		for i, content := range rig.rec.all() {
			names := namesOf(t, []*flagruntime.Content{content})
			if i < len(rig.rec.all())-1 {
				assert.Empty(t, names, "generation %d", i+1)
			}
		}

		rig.stop()
	})
}

// Two different files claim one flag set name and API key, and the source of the later file answers first: its file is
// served until the earlier source answers, and then the key moves to the earlier file once. The rank decides, as on a
// running relay; no generation serves neither of the two.
func TestStartup_EarlierRankTakesAClaimWhenItLoadsLate(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		earlier := newHeldStore(teamIn("team", "key-shared", "a", 1))
		later := newHeldStore(teamIn("team", "key-shared", "b", 2))
		releaseEarlier := earlier.hold(dirSets)

		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}
		rig := startUp(t, map[string]*heldStore{connA: earlier, connB: later}, specs)

		assert.Equal(t, []string{"team"}, rig.served(t))
		assert.Contains(t, string(lastBytes(rig.rec)), flagFile(2))

		releaseEarlier()
		synctest.Wait()

		status := rig.cons.Status()
		assert.True(t, status.Ready)
		assert.Equal(t, 1, status.FlagSets)
		assert.Equal(t, uint64(2), status.Generation, "one move of the key")

		joined := string(lastBytes(rig.rec))
		assert.Contains(t, joined, flagFile(1), "the earlier source's file serves the key now")
		assert.NotContains(t, joined, flagFile(2))

		problem, ok := problemOf(&status, connB, "flagsets/team.yaml")
		require.True(t, ok)
		assert.Contains(t, problem.Reason, "is claimed by")

		for i, content := range rig.rec.all() {
			assert.Equal(
				t,
				[]string{"team"},
				namesOf(t, []*flagruntime.Content{content}),
				fmt.Sprint("generation ", i+1),
			)
		}

		assert.Equal(t, uint64(2), status.ClaimMoves, "the name and the API key moved")
		assert.Equal(t, 2, strings.Count(rig.logs.String(), "a claim moved to the file of an earlier source"))
		assert.NotContains(t, rig.logs.String(), "key-shared", "no key in the log")

		rig.stop()
	})
}

// lastBytes is the bytes of every object of the last generation, one after the other.
func lastBytes(rec *recorder) []byte {
	all := rec.all()
	if len(all) == 0 {
		return nil
	}

	var out []byte

	for name := range all[len(all)-1].Objects {
		out = append(out, all[len(all)-1].Objects[name].Bytes...)
	}

	return out
}

// writtenCount is the number of generations that the cache directory was offered.
func (r *startRig) writtenCount() int {
	r.wmu.Lock()
	defer r.wmu.Unlock()

	return len(r.written)
}

// While another source has never been read, the generation of read sources is still written to the cache directory so a
// restart never serves a revoked key from a stale disk copy.
func TestStartup_ReadSourcesPersistWhileAnotherWaits(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		releaseB := storeB.hold(dirSets)
		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs)

		assert.Equal(t, 1, rig.cons.Status().FlagSets, "the loaded flag set is served")
		assert.False(t, rig.cons.Status().Ready)
		require.Equal(t, 1, rig.writtenCount(), "and is offered to the cache directory right away")
		assert.Len(t, rig.written[0].Objects, 2, "one flag set with its flag file and its document")

		saved := restoredOf(rig.written[0])

		// Restarting from that partial copy with both stores down restores storeA and keeps storeB unread.
		down := func() *heldStore {
			store := newHeldStore(nil)
			store.down.Store(true)

			return store
		}
		restarted := startUp(t, map[string]*heldStore{connA: down(), connB: down()}, specs, saved)
		assert.Equal(t, 1, restarted.cons.Status().FlagSets)
		assert.False(t, restarted.cons.Status().Ready)
		restarted.stop()

		time.Sleep(startBound - time.Second)
		synctest.Wait()
		assert.Equal(t, 1, rig.writtenCount(), "no duplicate write while the first pull is open")

		time.Sleep(time.Second)
		synctest.Wait()

		assert.False(t, rig.cons.Status().Ready)
		assert.Equal(t, 1, rig.writtenCount())

		releaseB()
		time.Sleep(24 * time.Hour) // the cut request is looked at again at the next poll
		synctest.Wait()

		assert.True(t, rig.cons.Status().Ready)
		require.Equal(t, 2, rig.writtenCount())
		assert.Len(t, rig.written[1].Objects, 4, "two flag sets, each with a flag file and its document")

		rig.stop()
	})
}

// A file that a listed place reports gone is gone at once, while another place cannot be listed; so is a flag set
// whose source was removed by a reload.
func TestStartup_DeletedFlagSetGoesWhileAnotherPlaceIsDown(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(merged(teamIn(nameTeam, "key-a", "a", 1), teamIn("team-c", "key-c", "c", 3)))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		storeD := newHeldStore(teamIn("team-d", "key-d", "d", 4))
		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB, "bucket-d": storeD}, specs)
		require.Equal(t, 3, rig.cons.Status().FlagSets)

		// another place fails its pass; a file of the first one is deleted
		storeB.down.Store(true)
		storeA.remove(dirSets + "team-c.yaml")
		time.Sleep(24 * time.Hour)
		synctest.Wait()

		status := rig.cons.Status()
		require.Len(t, status.Incomplete, 1)
		assert.Equal(t, 2, status.FlagSets, "the deleted flag set is gone, with its API key")
		assert.ElementsMatch(t, []string{nameTeam, nameTeamB}, rig.served(t))

		// a source is removed by a reload while the other place is still down: its flag sets go
		changed, err := rig.src.SetSources([]polling.SourceSpec{specs[1]})
		require.NoError(t, err)
		require.True(t, changed)
		synctest.Wait()

		status = rig.cons.Status()
		assert.Equal(t, 1, status.FlagSets)
		assert.Equal(t, []string{nameTeamB}, rig.served(t))

		rig.stop()
	})
}

// When the last source to report is empty, the state already persisted from the read source is kept without a duplicate
// write.
func TestStartup_CacheGetsTheStateWhenTheLastSourceReportsNothingNew(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(map[string]string{})
		releaseB := storeB.hold(dirSets)
		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		rig := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs)
		assert.Equal(t, 1, rig.writtenCount(), "the read source is saved without waiting for storeB")
		assert.False(t, rig.cons.Status().Ready)

		releaseB()
		synctest.Wait()

		assert.True(t, rig.cons.Status().Ready)
		assert.Equal(t, 1, rig.writtenCount(), "no duplicate write when nothing changed")
		assert.Equal(t, uint64(1), rig.cons.Status().Generation)

		rig.stop()
	})
}

// A source that stays silent does not stop the cache from following the others, and does not lose its cached part: the
// restored flag sets that it has not confirmed are in every generation that is written, so a restart with every store
// down serves both.
func TestStartup_SilentSourceKeepsItsCachedPart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		specs := []polling.SourceSpec{placeOf(connA, dirSets), placeOf(connB, dirSets)}

		// an earlier run saved both
		first := startUp(t, map[string]*heldStore{
			connA: newHeldStore(
				teamIn(nameTeam, "key-a", "a", 1),
			),
			connB: newHeldStore(teamIn(nameTeamB, "key-b", "b", 2)),
		}, specs)
		require.GreaterOrEqual(t, first.writtenCount(), 1)
		lastFirst := first.written[first.writtenCount()-1]
		require.Len(t, lastFirst.Objects, 4)
		saved := restoredOf(lastFirst)

		first.stop()

		// the restart: B is silent for ever, A changes after the bound
		storeA := newHeldStore(teamIn(nameTeam, "key-a", "a", 1))
		storeB := newHeldStore(teamIn(nameTeamB, "key-b", "b", 2))
		storeB.hold(dirSets)

		second := startUp(t, map[string]*heldStore{connA: storeA, connB: storeB}, specs, saved)
		assert.Equal(t, 2, second.cons.Status().FlagSets)
		assert.Equal(t, 1, second.cons.Status().Unconfirmed, "B's flag set is restored and not confirmed")

		time.Sleep(startBound)
		synctest.Wait()
		assert.True(t, second.cons.Status().Ready)

		storeA.put("flags/a.yaml", flagFile(10))
		time.Sleep(24 * time.Hour)
		synctest.Wait()

		require.GreaterOrEqual(t, second.writtenCount(), 1)

		last := second.written[second.writtenCount()-1]

		var all strings.Builder

		for _, obj := range last.Objects {
			_, _ = all.Write(obj.Bytes)
		}

		joined := all.String()

		assert.Contains(t, joined, flagFile(10), "the cache holds A's new state")
		assert.Contains(t, joined, flagFile(2), "and B's restored flag set")
		assert.NotContains(t, joined, flagFile(1))

		saved = restoredOf(last)

		second.stop()

		// a second restart with both stores down serves both
		down := func(files map[string]string) *heldStore {
			store := newHeldStore(files)
			store.down.Store(true)

			return store
		}
		third := startUp(t, map[string]*heldStore{connA: down(nil), connB: down(nil)}, specs, saved)

		status := third.cons.Status()
		assert.Equal(t, 2, status.FlagSets)
		assert.True(t, status.Ready, "a store that fails its first look has reported")
		assert.ElementsMatch(t, []string{nameTeam, nameTeamB}, third.served(t))

		third.stop()
	})
}

// A stop during the start wait ends the run at once and is no start timeout: the relay is not made ready by it, and the
// status does not say that the start deadline passed.
func TestStartup_StopDuringTheWaitIsNoStartTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cons := flagdata.New(&flagdata.Config{
			Applier: &recorder{}, Expected: []flagsource.Scope{downScope()}, StartDeadline: time.Now().Add(startBound),
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)

		go func() { done <- cons.Run(ctx, make(chan flagsource.Event)) }()

		synctest.Wait()
		cancel()
		synctest.Wait()

		require.NoError(t, <-done)
		assert.False(t, cons.Status().Ready)
		assert.False(t, cons.Status().StartTimedOut)
	})
}
