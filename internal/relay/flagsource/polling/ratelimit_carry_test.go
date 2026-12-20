package polling_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// carryRig is a rate limited source on a store with a paged listing: sets flag set files, each naming a flag file in
// the flags folder, and a clock that moves by step at every pass.
type carryRig struct {
	store   *memStore
	limited *ratelimit.Store
	src     *polling.Source
	served  map[string]int
	now     time.Time
}

func newCarryRig(t *testing.T, sets, perSecond int) *carryRig {
	t.Helper()

	rig := &carryRig{
		store:  newMemStore(nil),
		served: map[string]int{},
		now:    time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC),
	}
	rig.store.pageSize = 2
	fillSets(rig.store, sets)

	clockFn := func() time.Time { return rig.now }

	var lister *ratelimit.Lister

	rig.limited, lister = ratelimit.Wrap(connSrc, perSecond, rig.store, rig.store, clockFn)

	src, err := polling.New(&polling.Config{
		Backends:    map[string]polling.Backend{connSrc: {Store: rig.limited, Lister: lister}},
		Sources:     []polling.SourceSpec{sourceSpec()},
		Concurrency: 1,
		Now:         clockFn,
	})
	require.NoError(t, err)

	rig.src = src

	return rig
}

// run runs passes until every flag set file is served or max passes ran, and returns how many ran.
func (r *carryRig) run(t *testing.T, sets, maxPasses int, step time.Duration) int {
	t.Helper()

	passes := 0

	for passes < maxPasses && len(r.served) < sets {
		// a pass that the limit cut may fail: the next one goes on
		events, _ := pass(t, r.src)

		for i := range events {
			if events[i].Kind == flagsource.KindSet {
				r.served[events[i].Set.Key]++
			}
		}

		r.now = r.now.Add(step)
		passes++
	}

	return passes
}

// extra adds one flag set file, with its flag file, to the store, as a writer of the bucket does.
func (r *carryRig) addSet() {
	r.store.put("flags/f-new.yaml", flagFile(1))
	r.store.put(setsPrefix+"s-new.yaml", setNaming("key-new", "flags/f-new.yaml"))
}

// A source whose limit is at or below the requests of one listing, or one that a listing and the probes of the flags
// folder would use up, still reads every file: a pass that the limit cut keeps what it listed, so the next pass goes on
// with the reads. Six flag set files, a page of two keys, a clock that moves one second per pass.
func TestSource_Poll_RateLimitCarry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// goneSet is a flag set file that is deleted after the first pass, while its listing is kept.
		goneSet   string
		perSecond int
		step      time.Duration
		maxPasses int
		// wantPasses is the number of passes until every flag set file is served (maxPasses when none is).
		wantPasses int
		wantServed int
		// wantAddedWithin is the number of passes until a file added after that is served; -1 for no such step.
		wantAddedWithin int
		wantMaxGets     int
		wantLists       int
	}{
		{name: "limit equals the pages of the listing", perSecond: 3, step: time.Second, maxPasses: 40,
			wantPasses: 7, wantServed: 6, wantAddedWithin: 6, wantMaxGets: 1},
		{name: "limit below the pages of the listing", perSecond: 2, step: time.Second, maxPasses: 80,
			wantPasses: 11, wantServed: 6, wantAddedWithin: 10, wantMaxGets: 1},
		{name: "limit above the pages of the listing", perSecond: 5, step: time.Second, maxPasses: 40,
			wantPasses: 5, wantServed: 6, wantAddedWithin: 4, wantMaxGets: 1},
		{name: "one request per second", perSecond: 1, step: time.Second, maxPasses: 200,
			wantPasses: 21, wantServed: 6, wantAddedWithin: 19, wantMaxGets: 1},
		{name: "a kept listing older than three polls is not used", perSecond: 3, step: 200 * time.Second,
			maxPasses: 10, wantPasses: 10, wantServed: 0, wantAddedWithin: -1, wantLists: 30},
		{name: "a file deleted while its listing is kept is gone", perSecond: 3, step: time.Second, maxPasses: 30,
			goneSet: setsPrefix + "s-003.yaml", wantPasses: 30, wantServed: 5, wantAddedWithin: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const sets = 6

			rig := newCarryRig(t, sets, tt.perSecond)

			if tt.goneSet != "" {
				rig.run(t, sets, 1, tt.step)
				rig.store.remove(tt.goneSet)
			}

			passes := rig.run(t, sets, tt.maxPasses, tt.step)

			assert.Len(t, rig.served, tt.wantServed, "flag set files served")
			assert.Equal(t, tt.wantPasses, passes, "passes until every flag set file is served")

			if tt.wantLists > 0 {
				assert.Equal(t, tt.wantLists, rig.store.listsOf(setsPrefix), "listings of the flag sets")
			}

			if tt.wantMaxGets > 0 {
				for key := range rig.store.objects {
					assert.LessOrEqual(t, rig.store.getsOf(key), tt.wantMaxGets, "reads of %s", key)
				}
			}

			if tt.wantAddedWithin >= 0 {
				rig.addSet()

				assert.Equal(t, tt.wantAddedWithin, rig.run(t, sets+1, tt.maxPasses, tt.step),
					"passes until the added flag set file is served")
				assert.Len(t, rig.served, sets+1)
			}
		})
	}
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
