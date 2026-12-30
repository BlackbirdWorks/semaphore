package polling_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// carryStep is the poll interval of every rig, and the time that its clock moves at every pass: a source polls once per
// interval, so a rig where the two differ would hide a rule that counts intervals.
const carryStep = 30 * time.Second

// carryRig is a rate limited source on a store with a paged listing: sets flag set files, each naming a flag file in
// the flags folder, and a clock that moves by one poll interval at every pass.
type carryRig struct {
	store   *memStore
	limited *ratelimit.Store
	src     *polling.Source
	served  map[string]int
	present map[string]bool
	logs    *lineLog
	now     time.Time
	// every is how far the clock moves at a pass.
	every time.Duration
}

// lineLog collects the lines that the source logs.
type lineLog struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// backendStore is what a connection is made of.
type backendStore interface {
	objectstore.ObjectStore
	objectstore.Lister
}

// markerless is a store whose listing and probes carry no marker, as some S3 compatible stores do: a held file is
// revalidated with a conditional read.
type markerless struct{ *memStore }

func (l *lineLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, err := l.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("log: %w", err)
	}

	return n, nil
}

func (l *lineLog) lines(contains string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	count := 0

	for line := range strings.SplitSeq(l.buf.String(), "\n") {
		if strings.Contains(line, contains) {
			count++
		}
	}

	return count
}

func (l *lineLog) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

func newCarryRig(t *testing.T, sets, perSecond int) *carryRig {
	t.Helper()

	store := newMemStore(nil)
	store.pageSize = 2
	fillSets(store, sets)

	return newCarryRigOn(t, store, store, perSecond)
}

// newCarryRigOn is a rig on a store that the backend wraps; store is the one that counts the requests.
func newCarryRigOn(t *testing.T, store *memStore, backend backendStore, perSecond int) *carryRig {
	t.Helper()

	return newCarryRigEvery(t, store, backend, perSecond, carryStep)
}

// newCarryRigEvery is a rig whose poll interval, and clock step, is every.
func newCarryRigEvery(
	t *testing.T, store *memStore, backend backendStore, perSecond int, every time.Duration,
) *carryRig {
	t.Helper()

	rig := &carryRig{
		store:   store,
		served:  map[string]int{},
		present: map[string]bool{},
		logs:    &lineLog{},
		now:     time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC),
		every:   every,
	}

	clockFn := func() time.Time { return rig.now }

	var lister *ratelimit.Lister

	rig.limited, lister = ratelimit.Wrap(connSrc, perSecond, backend, backend, clockFn)

	src, err := polling.New(&polling.Config{
		Backends:     map[string]polling.Backend{connSrc: {Store: rig.limited, Lister: lister}},
		Sources:      []polling.SourceSpec{sourceSpec()},
		Concurrency:  1,
		PollInterval: every,
		Now:          clockFn,
		Logger:       slog.New(slog.NewTextHandler(rig.logs, nil)),
	})
	require.NoError(t, err)

	rig.src = src

	return rig
}

// step runs one pass, records what it served and which flag set files it saw, and moves the clock one interval.
func (r *carryRig) step(t *testing.T) {
	t.Helper()

	// a pass that the limit cut may fail: the next one goes on
	//nolint:errcheck // test checks concurrency or faults; return error not under test
	events, _ := pass(t, r.src)

	for i := range events {
		switch events[i].Kind {
		case flagsource.KindSet:
			r.served[events[i].Set.Key]++
		case flagsource.KindGone, flagsource.KindUnreadable:
		case flagsource.KindPass:
			r.present = map[string]bool{}

			for _, ref := range events[i].Present {
				r.present[ref.Key] = true
			}
		}
	}

	r.now = r.now.Add(r.every)
}

// run runs passes until done says so or max passes ran, and returns how many ran.
func (r *carryRig) run(t *testing.T, maxPasses int, done func() bool) int {
	t.Helper()

	passes := 0

	for passes < maxPasses && !done() {
		r.step(t)

		passes++
	}

	return passes
}

// allServed is done when every one of sets flag set files has been served.
func (r *carryRig) allServed(sets int) func() bool {
	return func() bool { return len(r.served) >= sets }
}

// requests is the requests that the store got: listings, probes of one key, and reads.
func (r *carryRig) requests() int {
	return int(r.store.lists.Load() + r.store.heads.Load() + r.store.gets.Load())
}

// runFullPasses runs passes until every set is served, and checks that every pass of the round but the last makes
// exactly limit requests: it is cut, and nothing is asked twice.
func (r *carryRig) runFullPasses(t *testing.T, sets, limit, maxPasses int) int {
	t.Helper()

	passes, spent := 0, 0

	for passes < maxPasses && len(r.served) < sets {
		r.step(t)

		passes++

		if len(r.served) < sets {
			assert.Equal(t, limit, r.requests()-spent, "requests of pass %d", passes)
		}

		spent = r.requests()
	}

	return passes
}

// ceilDiv is the number of passes that a round of requests needs with limit requests per pass.
func ceilDiv(requests, limit int) int { return (requests + limit - 1) / limit }

// roundRequests is the requests that one fresh round of a layout of sets flag set files makes when nothing limits it,
// and the requests that a round makes once the files are known (the listings and the probes only).
func roundRequests(t *testing.T, sets int) (int, int) {
	t.Helper()

	store := newMemStore(nil)
	store.pageSize = 2
	fillSets(store, sets)

	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)

	first := int(store.lists.Load() + store.heads.Load() + store.gets.Load())

	_, err = pass(t, src)
	require.NoError(t, err)

	return first, int(store.lists.Load()+store.heads.Load()+store.gets.Load()) - first
}

// addSet adds one flag set file, with its flag file, to the store, as a writer of the bucket does.
func (r *carryRig) addSet() {
	r.store.put("flags/f-new.yaml", flagFile(1))
	r.store.put(setsPrefix+"s-new.yaml", setNaming("key-new", "flags/f-new.yaml"))
}

// A round of R requests ends in ceil(R / limit) passes, for every limit of one or more and every size of layout: a cut
// pass keeps what it paid for, the next one goes on, and nothing is asked twice. The poll interval is the clock step.
func TestSource_Poll_RateLimitRoundBound(t *testing.T) {
	t.Parallel()

	for _, sets := range []int{4, 6, 10, 20, 30, 50} {
		for _, limit := range []int{1, 2, 3, 4, 5, 8} {
			if sets == 50 && limit != 1 && limit != 3 {
				continue
			}

			t.Run(fmt.Sprintf("%d sets, limit %d", sets, limit), func(t *testing.T) {
				t.Parallel()

				first, _ := roundRequests(t, sets)

				rig := newCarryRig(t, sets, limit)

				passes := rig.runFullPasses(t, sets, limit, ceilDiv(first, limit)+10)

				assert.Len(t, rig.served, sets)
				assert.Equal(
					t,
					ceilDiv(rig.requests(), limit),
					passes,
					"passes of a round of %d requests",
					rig.requests(),
				)
				assert.LessOrEqual(t, rig.requests(), first+2, "a round asks no more than an unlimited pass does")

				for key := range rig.store.objects {
					assert.LessOrEqual(t, rig.store.getsOf(key), 1, "reads of %s", key)
				}
			})
		}
	}
}

// A folder scan that the limit cuts goes on from its page token at the next pass: the folder costs its pages, not a
// probe for each key. Four flag files make two pages of the folder, which one pass of an unlimited source reads without
// a probe.
func TestSource_Poll_RateLimitFolderContinues(t *testing.T) {
	t.Parallel()

	const sets = 4

	_, unlimitedHeads := func() (int, int64) {
		store := newMemStore(nil)
		store.pageSize = 2
		fillSets(store, sets)

		_, err := pass(t, newSource(t, store, nil))
		require.NoError(t, err)

		return 0, store.heads.Load()
	}()

	for _, limit := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			t.Parallel()

			rig := newCarryRig(t, sets, limit)
			passes := rig.run(t, 40, rig.allServed(sets))

			assert.Equal(t, ceilDiv(rig.requests(), limit), passes)
			assert.Equal(t, 2, rig.store.listsOf("flags/"), "pages of the folder: each read once")
			assert.Equal(t, unlimitedHeads, rig.store.heads.Load(), "probes of single keys")
		})
	}
}

// After the round ended, the next round lists fresh: a file that changed, was added or deleted is seen within the bound
// of two rounds, ceil(R / limit) passes each.
func TestSource_Poll_RateLimitSteadyState(t *testing.T) {
	t.Parallel()

	const sets = 6

	for _, limit := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			t.Parallel()

			first, steady := roundRequests(t, sets)
			rig := newCarryRig(t, sets, limit)

			rig.run(t, ceilDiv(first, limit)+10, rig.allServed(sets))
			require.Len(t, rig.served, sets)

			// a changed flag file is served again within two rounds; a round now costs the listings, the probes and one read
			bound := 2 * ceilDiv(steady+1, limit)
			before := rig.served[setsPrefix+"s-002.yaml"]

			rig.store.put("flags/f-002.yaml", flagFile(2))

			passes := rig.run(t, bound+5, func() bool { return rig.served[setsPrefix+"s-002.yaml"] > before })
			assert.LessOrEqual(t, passes, bound, "passes until the changed flag file is served")
			assert.Greater(t, rig.served[setsPrefix+"s-002.yaml"], before)

			// an added flag set file is served within two rounds
			rig.addSet()

			bound = 2 * ceilDiv(steady+2, limit)
			passes = rig.run(t, bound+5, func() bool { return rig.served[setsPrefix+"s-new.yaml"] > 0 })
			assert.LessOrEqual(t, passes, bound, "passes until the added flag set file is served")

			// a deleted flag set file is no longer served within two rounds
			rig.store.remove(setsPrefix + "s-003.yaml")

			bound = 2 * ceilDiv(steady+3, limit)
			passes = rig.run(t, bound+5, func() bool { return !rig.present[setsPrefix+"s-003.yaml"] })
			assert.LessOrEqual(t, passes, bound, "passes until the deleted flag set file is gone")
			assert.False(t, rig.present[setsPrefix+"s-003.yaml"])
		})
	}
}

// A file that is deleted after the pass that listed it, while the round keeps the listing, is found missing when it is
// read: it is never served.
func TestSource_Poll_RateLimitDeletedInRound(t *testing.T) {
	t.Parallel()

	rig := newCarryRig(t, 6, 3)
	rig.step(t)
	rig.store.remove(setsPrefix + "s-003.yaml")

	rig.run(t, 30, rig.allServed(6))
	rig.run(t, 10, func() bool { return false })

	assert.Len(t, rig.served, 5)
	assert.NotContains(t, rig.served, setsPrefix+"s-003.yaml")
}

// A store error that is not the limit drops the round: the next pass lists fresh, not from the kept token.
func TestSource_Poll_RateLimitErrorDropsRound(t *testing.T) {
	t.Parallel()

	rig := newCarryRig(t, 6, 2)

	// the first pass lists two pages of three and keeps the token of the third
	rig.step(t)
	require.Len(t, rig.store.listTokens(), 2)

	// the pass that goes on from that token fails with a store error
	rig.store.failErr = errDown
	rig.store.failList = true
	rig.step(t)

	rig.store.failList = false

	tokens := len(rig.store.listTokens())
	assert.NotEmpty(t, rig.store.listTokens()[tokens-1], "the failing pass went on from the kept token")

	rig.step(t)

	assert.Empty(t, rig.store.listTokens()[tokens], "the next pass lists from the first page")
}

func (m markerless) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	page, err := m.memStore.List(ctx, req)

	for i := range page.Entries {
		page.Entries[i].Marker = ""
	}

	return page, err
}

func (m markerless) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	item, err := m.memStore.Head(ctx, key)
	item.Marker = ""

	return item, err
}

// Revalidation with If-None-Match under a limit costs one request per file, and an answer of "not modified" keeps the
// parsed file: a changed flag file is still read whole and served.
func TestSource_Poll_RateLimitConditionalRead(t *testing.T) {
	t.Parallel()

	const sets, limit = 4, 3

	store := newMemStore(nil)
	store.pageSize = 2
	fillSets(store, sets)

	rig := newCarryRigOn(t, store, markerless{store}, limit)
	rig.run(t, 60, rig.allServed(sets))
	require.Len(t, rig.served, sets)

	// the next rounds list, probe and revalidate each flag file once, and read nothing whole
	getsBefore, notModified := store.gets.Load(), store.notModified.Load()

	passes := rig.run(t, 40, func() bool { return false })
	files := int64(sets)

	assert.Positive(t, store.notModified.Load()-notModified, "conditional reads answered not modified")
	assert.Equal(t, store.gets.Load()-getsBefore, store.notModified.Load()-notModified,
		"every read of a held file is a conditional one that the store answered with not modified")
	assert.LessOrEqual(t, store.gets.Load()-getsBefore, int64(passes*limit), "no more reads than the limit allows")
	assert.GreaterOrEqual(t, store.notModified.Load()-notModified, files, "each file is revalidated")

	// a changed flag file is read whole and served
	before := rig.served[setsPrefix+"s-002.yaml"]

	store.put("flags/f-002.yaml", flagFile(2))
	rig.run(t, 40, func() bool {
		return rig.served[setsPrefix+"s-002.yaml"] > before+0 && store.getsOf("flags/f-002.yaml") > 0
	})

	assert.Positive(t, store.getsOf("flags/f-002.yaml"))
}

// A round that needs more than three passes logs one warning, naming the limit and the passes, and no object key.
func TestSource_Poll_RateLimitWarnsOnce(t *testing.T) {
	t.Parallel()

	rig := newCarryRig(t, 10, 1)
	rig.run(t, 200, rig.allServed(10))

	require.Len(t, rig.served, 10)
	assert.Equal(t, 1, rig.logs.lines("the request limit is small"), "warnings in one round: %s", rig.logs.text())
	assert.Contains(t, rig.logs.text(), "limit=1")
	assert.Contains(t, rig.logs.text(), "passes=4")
	assert.NotContains(t, rig.logs.text(), "key-")
	assert.NotContains(t, rig.logs.text(), "s-00")

	quiet := newCarryRig(t, 4, 8)
	quiet.run(t, 20, quiet.allServed(4))

	assert.Equal(t, 0, quiet.logs.lines("the request limit is small"))
}

// A change of the places drops the round: the next pass lists fresh with the new places, not from the listing that the
// round kept. (An asked pass and a polled pass are the same pass of the same lane, so an asked pass goes on with
// the open round by construction.)
func TestSource_Poll_RateLimitReloadDropsRound(t *testing.T) {
	t.Parallel()

	rig := newCarryRig(t, 6, 2)
	rig.step(t)

	tokens := len(rig.store.listTokens())

	changed, err := rig.src.SetSources([]polling.SourceSpec{sourceSpec(), {Connection: connSrc, Prefix: otherPrefix}})
	require.NoError(t, err)
	require.True(t, changed)

	rig.step(t)

	assert.Empty(
		t,
		rig.store.listTokens()[tokens],
		"the first request lists from the first page, not from the kept token",
	)
}

// A source with no request limit lists and reads exactly as before: nothing is kept between its passes.
func TestSource_Poll_NoLimitRequests(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)
	store.pageSize = 2
	fillSets(store, 6)

	src := newSource(t, store, nil)

	got := make([][3]int64, 0, 3)

	for range 3 {
		before := [3]int64{store.lists.Load(), store.heads.Load(), store.gets.Load()}
		_, err := pass(t, src)
		require.NoError(t, err)

		got = append(got, [3]int64{
			store.lists.Load() - before[0], store.heads.Load() - before[1], store.gets.Load() - before[2],
		})
	}

	// lists, heads and reads of each pass
	assert.Equal(t, [][3]int64{{5, 2, 12}, {3, 6, 0}, {3, 6, 0}}, got)
}

// Passes that come faster than the limiter refills do not drop the round: a pass that paid nothing changes nothing.
// With a limit of one request a second and a pass every 200 ms, four passes in five pay nothing, and the round still
// ends: every request is paid once, no file is read twice, and the passes are the ones that the limiter allows (one
// request per second, so 5 passes for each request, and the pass after the last request ends the round).
func TestSource_Poll_RateLimitFasterThanRefill(t *testing.T) {
	t.Parallel()

	const sets = 6

	store := newMemStore(nil)
	store.pageSize = 2
	fillSets(store, sets)

	rig := newCarryRigEvery(t, store, store, 1, 200*time.Millisecond)
	first, _ := roundRequests(t, sets)

	passes := rig.run(t, 5*first+20, rig.allServed(sets))

	assert.Len(t, rig.served, sets)
	assert.LessOrEqual(t, rig.requests(), first, "a round asks no more than an unlimited pass does")
	assert.GreaterOrEqual(t, rig.requests(), first-2)
	assert.InDelta(t, 5*rig.requests(), passes, 5, "the limiter allows one request a second: five passes for each")

	for key := range rig.store.objects {
		assert.LessOrEqual(t, rig.store.getsOf(key), 1, "reads of %s", key)
	}

	assert.Equal(t, 0, rig.logs.lines("let no request through"), "no round was dropped: %s", rig.logs.text())
}

// Asked passes in the same second as a poll pay nothing and do not drop the round: 50 passes with no time between
// them, then the round goes on.
func TestSource_Poll_RateLimitAskedPassesKeepRound(t *testing.T) {
	t.Parallel()

	const sets = 6

	rig := newCarryRig(t, sets, 1)
	first, _ := roundRequests(t, sets)

	rig.step(t)
	rig.step(t)

	rig.every = 0

	rig.step(t)

	paid := rig.requests()

	for range 50 {
		rig.step(t)
	}

	assert.Equal(t, paid, rig.requests(), "passes with no time between them pay nothing")

	rig.every = carryStep
	rig.run(t, ceilDiv(first, 1)+5, rig.allServed(sets))

	assert.Len(t, rig.served, sets)
	assert.LessOrEqual(t, rig.requests(), first, "nothing was asked twice")

	for key := range rig.store.objects {
		assert.LessOrEqual(t, rig.store.getsOf(key), 1, "reads of %s", key)
	}
}
