package segmentruntime_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	segLifeC   = "life-c"
	lifeSets   = 2
	lifeLookup = "    connection: audiences\n    mode: lookup\n"
	lifeV1     = "    version: {value: v1}\n"
	carol      = "carol"
)

var errLifeStore = errors.New("the store failed")

// gatedBinder serves one in-memory source whose lookups wait for the test.
type gatedBinder struct {
	source  *segmenttest.MemorySource
	entered chan struct{}
	gate    chan struct{}
}

type gatedProvider struct {
	segment.NoCapabilities

	owner *gatedBinder
}

// liveView is the view that the lookups use: the reload swaps it, as the engine swaps its runtime.
type liveView struct {
	view atomic.Pointer[segmentruntime.View]
}

// vetoRig is an engine that runs on the segments of the tests, with a hook that refuses the swap on demand.
type vetoRig struct {
	holder *flagruntime.Holder
	eng    *flagruntime.Engine
	veto   atomic.Bool
	vetoed atomic.Int64
	rev    uint64
}

// freshBinder binds a new in-memory store at each call, so that the store of a generation is told from the one before.
type freshBinder struct {
	sources []*segmenttest.MemorySource
	mu      sync.Mutex
}

// layoutBinder is a store that says which layout a lookup definition with no layout gets.
type layoutBinder struct {
	inner  *memBinder
	layout segment.Layout
}

// seenBinder records the largest id limit that the bind call was given.
type seenBinder struct {
	inner *memBinder
	max   atomic.Int64
}

// lifeSeg is the lookup segment of the given name with the given lines after its mode.
func lifeSeg(name, extra string) string {
	return "  - name: " + name + "\n" + lifeLookup + extra
}

func lifeDoc(segs ...string) string {
	return segHeader + strings.Join(segs, "")
}

func lifeSource() *segmenttest.MemorySource {
	return segmenttest.NewMemorySource(map[string][]string{
		segLRUA: {memberAlice, memberBob}, segLRUB: {memberAlice, memberBob}, segLifeC: {memberAlice, memberBob},
	})
}

func lifeEnv(binder segmentruntime.Binder) *segmentruntime.Env {
	failures := 3

	return &segmentruntime.Env{
		Binder: binder,
		Resolver: &bootstrap.SegmentResolver{Default: bootstrap.SegmentTuning{
			Breaker: flagspec.BreakerSettings{Failures: &failures},
		}},
	}
}

// missOne asks for an id that no cache has, and ignores the answer: a failing store makes it a failed call.
func missOne(view *segmentruntime.View, name string) {
	lookups := []segment.Lookup{{Segment: name, ID: carol}}

	//nolint:errcheck // test checks error path or returned state directly
	_ = view.Contains(context.Background(), lookups)
}

// The cache of a segment lives with the segment object: a reload where the definition of a segment did not change keeps
// its entries, its breaker and its version; any change of that definition gives a new object, empty; a segment that is
// added is new and one that is removed is dropped. The other segments never feel it.
func TestLifetime_ASegmentIsAnObjectOfItsOwn(t *testing.T) {
	t.Parallel()

	base := lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 1m}\n"+lifeV1), lifeSeg(segLRUB, "    lru: {ttl: 1m}\n"+lifeV1))

	tests := []struct {
		name         string
		next         string
		wantA, wantB int // entries after the reload: 1 is the object that was kept, 0 a new one
		wantC        bool
		wantNoB      bool
	}{
		{name: "an identical reload keeps everything", next: base, wantA: 1, wantB: 1},
		{
			name: "the ttl of one segment changes: only its cache is empty",
			next: lifeDoc(
				lifeSeg(segLRUA, "    lru: {ttl: 2m}\n"+lifeV1),
				lifeSeg(segLRUB, "    lru: {ttl: 1m}\n"+lifeV1),
			),
			wantA: 0,
			wantB: 1,
		},
		{
			name: "a field that is no lru of the neighbour changes: the neighbour is new, the first keeps its cache",
			next: lifeDoc(
				lifeSeg(
					segLRUA,
					"    lru: {ttl: 1m}\n"+lifeV1,
				),
				lifeSeg(segLRUB, "    key: other\n    lru: {ttl: 1m}\n"+lifeV1),
			),
			wantA: 1, wantB: 0,
		},
		{
			name: "the failure policy is no part of the object",
			next: lifeDoc(
				lifeSeg(
					segLRUA,
					"    onError: member\n    lru: {ttl: 1m}\n"+lifeV1,
				),
				lifeSeg(segLRUB, "    lru: {ttl: 1m}\n"+lifeV1),
			),
			wantA: 1, wantB: 1,
		},
		{
			name: "a segment is added: the others keep their caches",
			next: base + lifeSeg(segLifeC, "    lru: {ttl: 1m}\n"+lifeV1), wantA: 1, wantB: 1, wantC: true,
		},
		{
			name: "a segment is removed: the other keeps its cache",
			next: lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 1m}\n"+lifeV1)), wantA: 1, wantNoB: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lifeSource()
			builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

			view := buildAndCommit(t, builder, viewContent(t, base)).Runtime.FlagSets["a"].Segments.View
			askOne(t, view, source, segLRUA)
			askOne(t, view, source, segLRUB)

			// one failed call each: the breakers hold one failure
			source.Fail(segmenttest.OpContains, errLifeStore)
			missOne(view, segLRUA)
			missOne(view, segLRUB)
			source.Fail(segmenttest.OpContains, nil)

			before := view.LookupStatus()
			require.Equal(t, 1, before[segLRUA].Failures)
			require.Equal(t, 1, before[segLRUB].Failures)

			next := buildAndCommit(t, builder, revisionContent(t, 2, tt.next)).Runtime.FlagSets["a"].Segments.View
			status := next.LookupStatus()

			assert.Equal(t, tt.wantA, status[segLRUA].Entries, "entries of the first segment")
			assert.Equal(t, tt.wantA, status[segLRUA].Failures, "the breaker goes with the object")
			assert.Equal(t, "v1", status[segLRUA].Version)

			if tt.wantNoB {
				assert.NotContains(t, status, segLRUB)
			} else {
				assert.Equal(t, tt.wantB, status[segLRUB].Entries, "entries of the second segment")
				assert.Equal(t, tt.wantB, status[segLRUB].Failures)
				assert.Equal(t, "v1", status[segLRUB].Version, "a published version is installed on a new object too")
			}

			if tt.wantC {
				assert.Zero(t, status[segLifeC].Entries)
			}
		})
	}
}

// Any change of the text of the definition of a segment gives a new object, also one that changes nothing in how the
// segment is served (an lru equal to the defaults, the interval of a version): the definition is compared as written.
func TestLifetime_AnyChangeOfTheDefinitionIsANewObject(t *testing.T) {
	t.Parallel()

	const (
		keyed = "    version: {key: k, interval: 1s}\n"
		plain = "    lru: {ttl: 1m}\n"
	)

	tests := []struct {
		name      string
		base      string
		next      string
		wantEmpty bool
	}{
		{name: "nothing changes", base: plain + lifeV1, next: plain + lifeV1},
		{
			name:      "only the version value",
			base:      plain + lifeV1,
			next:      plain + "    version: {value: v2}\n",
			wantEmpty: true,
		},
		{
			name:      "only the version key",
			base:      plain + keyed,
			next:      plain + "    version: {key: other, interval: 1s}\n",
			wantEmpty: true,
		},
		{
			name:      "only the version interval",
			base:      plain + keyed,
			next:      plain + "    version: {key: k, interval: 2s}\n",
			wantEmpty: true,
		},
		{name: "an lru that is empty is added", base: lifeV1, next: "    lru: {}\n" + lifeV1, wantEmpty: true},
		{
			name:      "an lru equal to the defaults is added",
			base:      lifeV1,
			next:      "    lru: {ttl: 30s}\n" + lifeV1,
			wantEmpty: true,
		},
		{name: "only the key", base: plain + lifeV1, next: plain + lifeV1 + "    key: other\n", wantEmpty: true},
		{
			name:      "an explicit default layout is no change",
			base:      plain + lifeV1,
			next:      plain + lifeV1 + "    layout: set\n",
			wantEmpty: false,
		},
		{
			name: "an explicit default missing key is no change",
			base: plain + lifeV1,
			next: plain + lifeV1 + "    missingKey: notMember\n",
		},
		{
			name:      "only the missing key",
			base:      plain + lifeV1,
			next:      plain + lifeV1 + "    missingKey: unknown\n",
			wantEmpty: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lifeSource()
			builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

			view := buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, tt.base)))).
				Runtime.FlagSets["a"].Segments.View
			askOne(t, view, source, segLRUA)

			source.Fail(segmenttest.OpContains, errLifeStore)
			missOne(view, segLRUA)
			source.Fail(segmenttest.OpContains, nil)

			status := buildAndCommit(t, builder, revisionContent(t, 2, lifeDoc(lifeSeg(segLRUA, tt.next)))).
				Runtime.FlagSets["a"].Segments.View.LookupStatus()[segLRUA]

			want := 1
			if tt.wantEmpty {
				want = 0
			}

			assert.Equal(t, want, status.Entries, "entries")
			assert.Equal(t, want, status.Failures, "the breaker goes with the object")
		})
	}
}

// Off to on by a reload starts the version poll of the segment, and on to off ends it: the cache is dropped or built
// with the segment, so a version bump reaches the entries the new cache holds.
func TestLifetime_TheCacheSwitchedByAReloadFollowsItsVersion(t *testing.T) {
	t.Parallel()

	const versionKey = "    version: {key: life-version, interval: 1s}\n"

	start := time.Unix(1_000, 0)
	enabled := lifeDoc(lifeSeg(segLRUA, "    lru: {}\n"+versionKey))
	disabled := lifeDoc(lifeSeg(segLRUA, "    lru: {enabled: false}\n"+versionKey))

	t.Run("off to on", func(t *testing.T) {
		t.Parallel()

		source := lifeSource()
		builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

		first := buildAndCommit(t, builder, viewContent(t, disabled)).Runtime.FlagSets["a"].Segments.View
		require.NoError(t, first.RefreshVersions(t.Context(), start))
		assert.Zero(t, source.Calls(segmenttest.OpVersion), "no cache, no version read")

		view := buildAndCommit(t, builder, revisionContent(t, 2, enabled)).Runtime.FlagSets["a"].Segments.View
		require.NoError(t, view.RefreshVersions(t.Context(), start.Add(10*time.Second)))
		assert.Equal(t, 1, source.Calls(segmenttest.OpVersion), "the new cache is polled from the start")
		assert.NotEmpty(t, view.LookupStatus()[segLRUA].Version)

		assert.Equal(t, 1, askOne(t, view, source, segLRUA))
		assert.Equal(t, 0, askOne(t, view, source, segLRUA), "cached")

		source.Set(segLRUA, []string{memberBob}) // the members change and the version moves
		require.NoError(t, view.RefreshVersions(t.Context(), start.Add(20*time.Second)))

		lookups := []segment.Lookup{{Segment: segLRUA, ID: memberAlice}}
		require.NoError(t, view.Contains(t.Context(), lookups))
		assert.Equal(t, segment.NotMember, lookups[0].State, "the answer after the poll is fresh")
	})

	t.Run("on to off", func(t *testing.T) {
		t.Parallel()

		source := lifeSource()
		builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

		first := buildAndCommit(t, builder, viewContent(t, enabled)).Runtime.FlagSets["a"].Segments.View
		require.NoError(t, first.RefreshVersions(t.Context(), start))
		askOne(t, first, source, segLRUA)
		require.Equal(t, 1, source.Calls(segmenttest.OpVersion))

		view := buildAndCommit(t, builder, revisionContent(t, 2, disabled)).Runtime.FlagSets["a"].Segments.View
		assert.Zero(t, view.LookupStatus()[segLRUA].Entries, "the entries are gone at once")
		assert.True(t, view.LookupStatus()[segLRUA].CacheOff)

		require.NoError(t, view.RefreshVersions(t.Context(), start.Add(10*time.Second)))
		assert.Equal(t, 1, source.Calls(segmenttest.OpVersion), "no version read after the switch")
	})
}

// A version that the document carries is installed on the object of a segment that is new, and kept on one that is not.
func TestLifetime_TheVersionOfADocumentIsCarried(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		next        string
		wantEntries int
	}{
		{name: "an unchanged segment keeps its version and its entries", next: "{ttl: 1m}", wantEntries: 1},
		{name: "a changed segment is new and gets the published version", next: "{ttl: 2m}", wantEntries: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lifeSource()
			builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

			view := buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 1m}\n"+lifeV1)))).
				Runtime.FlagSets["a"].Segments.View
			askOne(t, view, source, segLRUA)

			next := buildAndCommit(
				t, builder, revisionContent(t, 2, lifeDoc(lifeSeg(segLRUA, "    lru: "+tt.next+"\n"+lifeV1))),
			).Runtime.FlagSets["a"].Segments.View

			status := next.LookupStatus()[segLRUA]
			assert.Equal(t, "v1", status.Version)
			assert.Equal(t, tt.wantEntries, status.Entries)
		})
	}
}

// Contains reads the store, then holds the answer until the test lets it go: the answer is the one of its time.
func (p gatedProvider) Contains(ctx context.Context, lookups []segment.Lookup) error {
	err := p.owner.source.Contains(ctx, lookups)
	if err != nil {
		return fmt.Errorf("gated lookup: %w", err)
	}

	p.owner.entered <- struct{}{}

	select {
	case <-p.owner.gate:
	case <-ctx.Done():
		return fmt.Errorf("gated lookup: %w", ctx.Err())
	}

	return nil
}

func (b *gatedBinder) Bind(
	_ string, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: gatedProvider{owner: b}, Versioner: b.source, Source: b.source}, nil
}

// A lookup that is in flight when its segment is replaced finishes against the object it started with: its answer is
// not written into the new cache, so the next lookup does not see a member that the store no longer has.
func TestLifetime_ALookupInFlightDoesNotWriteTheNewObject(t *testing.T) {
	t.Parallel()

	binder := &gatedBinder{
		source:  lifeSource(),
		entered: make(chan struct{}, 8),
		gate:    make(chan struct{}),
	}
	builder := viewBuilderWith(t, lifeEnv(binder))

	first := buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 1m}\n")))).
		Runtime.FlagSets["a"].Segments.View

	var wg sync.WaitGroup

	lookups := []segment.Lookup{{Segment: segLRUA, ID: memberAlice}}

	wg.Go(func() {
		assert.NoError(t, first.Contains(context.Background(), lookups))
	})

	<-binder.entered // the lookup is in the store, held

	// the segment changes and the store no longer has alice
	binder.source.Set(segLRUA, []string{memberBob})

	next := buildAndCommit(t, builder, revisionContent(t, 2, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 2m}\n")))).
		Runtime.FlagSets["a"].Segments.View

	close(binder.gate)
	wg.Wait()

	assert.Equal(t, segment.Member, lookups[0].State, "the lookup in flight keeps the answer it asked for")
	assert.Zero(t, next.LookupStatus()[segLRUA].Entries, "nothing of it is in the new cache")

	again := []segment.Lookup{{Segment: segLRUA, ID: memberAlice}}
	require.NoError(t, next.Contains(t.Context(), again))
	assert.Equal(t, segment.NotMember, again[0].State, "the new object asks the store: newest state wins")
}

// firstGeneration builds the first generation and returns the live view with a weak pointer to it: what the first
// generation made must be free to go once the reloads left it behind.
func firstGeneration(t *testing.T, builder *flagruntime.Builder) (*liveView, weak.Pointer[segmentruntime.View]) {
	t.Helper()

	first := buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 1m}\n")))).
		Runtime.FlagSets["a"].Segments.View

	return newLiveView(first), weak.Make(first)
}

// Lookups run while the segments are reloaded over and over (a ttl that changes every time, a neighbour that comes and
// goes): the race detector sees nothing, and every answer is right. The first generation is garbage at the end, and
// the segment that was removed is not served.
func TestLifetime_ReloadsWhileLookupsRun(t *testing.T) {
	t.Parallel()

	const reloads = 3000

	source := lifeSource()
	builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

	live, dropped := firstGeneration(t, builder)

	var wg sync.WaitGroup

	done := make(chan struct{})

	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}

				lookups := []segment.Lookup{{Segment: segLRUA, ID: memberAlice}}
				if assert.NoError(t, live.get().Contains(context.Background(), lookups)) {
					assert.Equal(t, segment.Member, lookups[0].State)
				}
			}
		})
	}

	for i := range reloads {
		extra := ""
		if i%2 == 0 {
			extra = lifeSeg(segLRUB, "    lru: {ttl: 1m}\n")
		}

		ttl := []string{"1m", "2m", "3m"}[i%3]
		doc := lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: "+ttl+"}\n"), extra)
		live.set(buildAndCommit(t, builder, revisionContent(t, uint64(i+2), doc)).Runtime.FlagSets["a"].Segments.View)
	}

	close(done)
	wg.Wait()

	final := live.get().LookupStatus()
	assert.Len(t, final, 1, "the segment that came and went is not served any more")
	assert.Contains(t, final, segLRUA)

	// the objects of the first generation are not kept alive by what came after: the weak pointer to its view clears
	for range 100 {
		//nolint:revive // forces GC to assert weak pointer to prior generation clears
		runtime.GC()

		if dropped.Value() == nil {
			return
		}
	}

	assert.Nil(t, dropped.Value(), "a dropped generation is garbage")
}

func newLiveView(view *segmentruntime.View) *liveView {
	l := &liveView{}
	l.view.Store(view)

	return l
}

func (l *liveView) get() *segmentruntime.View { return l.view.Load() }

func (l *liveView) set(view *segmentruntime.View) { l.view.Store(view) }

// A candidate of an older generation than the last one that was committed does not put the running state back.
func TestLifetime_AStaleCommitIsIgnored(t *testing.T) {
	t.Parallel()

	source := lifeSource()
	builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

	buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 1m}\n"))))

	older, err := builder.Build(t.Context(), revisionContent(t, 2, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 2m}\n"))))
	require.NoError(t, err)

	newer, err := builder.Build(t.Context(), revisionContent(t, 3, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 3m}\n"))))
	require.NoError(t, err)

	builder.Commit(newer)
	builder.Commit(older)

	view := newer.Runtime.FlagSets["a"].Segments.View
	assert.Equal(
		t,
		3*time.Minute,
		view.LookupStatus()[segLRUA].TTL,
		"the older candidate left the settings as they were",
	)
}

// manySetContent is the content with n flag sets that share one segments object.
func manySetContent(tb testing.TB, revision uint64, doc string, n int) *flagruntime.Content {
	tb.Helper()

	sets := make([]flagspec.FlagSet, 0, n)
	for i := range n {
		name := "set" + strconv.Itoa(i)
		sets = append(sets, flagspec.FlagSet{
			Name: name, Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{"key-" + name},
		})
	}

	return content(revision, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(viewFlagsYAML)),
		segObject: segObj(doc),
		setsName:  setsObj(tb, sets...),
	})
}

// liveState is what a view of the running generation shows of its segment objects.
func liveState(view *segmentruntime.View) map[string]resolver.SegmentStatus {
	return view.LookupStatus()
}

// A candidate that stops after its segments were prepared (a later flag set fails to build, the context ends between
// the prepare and the commit, the swap is refused) changes nothing of the objects that serve: entries, options,
// breaker and version of every live segment stay as they were.
func TestLifetime_ACandidateThatStopsAfterThePrepareChangesNothing(t *testing.T) {
	t.Parallel()

	const current = "    lru: {ttl: 1m}\n" + lifeV1

	changed := lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 2m}\n"+lifeV1), lifeSeg(segLRUB, current))
	base := lifeDoc(lifeSeg(segLRUA, current), lifeSeg(segLRUB, current))

	setup := func(t *testing.T) (*flagruntime.Builder, *segmentruntime.View, *segmenttest.MemorySource) {
		t.Helper()

		source := lifeSource()
		builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))
		view := buildAndCommit(t, builder, manySetContent(t, 1, base, lifeSets)).Runtime.FlagSets["set0"].Segments.View

		askOne(t, view, source, segLRUA)
		askOne(t, view, source, segLRUB)

		source.Fail(segmenttest.OpContains, errLifeStore)
		missOne(view, segLRUA)
		source.Fail(segmenttest.OpContains, nil)

		return builder, view, source
	}

	t.Run(
		"the context ends at each step of a build (it is looked at only before the segments are prepared)",
		func(t *testing.T) {
			t.Parallel()

			for limit := range 8 {
				builder, view, source := setup(t)
				before := liveState(view)

				candidate, err := builder.Build(
					&failsAfter{limit: int64(limit)},
					manySetContent(t, 2, changed, lifeSets),
				)
				assert.Equal(t, before, liveState(view), "limit %d: the live objects are untouched (%v)", limit, err)
				assert.Equal(t, 0, askOne(t, view, source, segLRUA), "limit %d: the cached entry still answers", limit)

				if err == nil {
					assert.NotNil(t, candidate)
				}
			}
		},
	)

	t.Run("a candidate that is built and never committed", func(t *testing.T) {
		t.Parallel()

		builder, view, source := setup(t)
		before := liveState(view)

		_, err := builder.Build(context.Background(), manySetContent(t, 2, changed, lifeSets))
		require.NoError(t, err)

		assert.Equal(t, before, liveState(view), "a veto of the swap or a context that ends before the commit")
		assert.Equal(t, 0, askOne(t, view, source, segLRUA))
		assert.Equal(t, 1, liveState(view)[segLRUA].Failures, "the breaker count is kept")
	})
}

func startVetoRig(t *testing.T, binder segmentruntime.Binder) *vetoRig {
	t.Helper()

	rig := &vetoRig{holder: flagruntime.NewHolder()}
	stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
	hooks := flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
		if rig.veto.Load() {
			rig.vetoed.Add(1)

			return errLifeStore
		}

		return nil
	}}

	rig.eng = flagruntime.NewEngine(nil, newService(t), rig.holder, flagruntime.WithSegmentStores(stores),
		flagruntime.WithSegments(lifeEnv(binder)), flagruntime.WithHooks(hooks))

	ctx, cancel := context.WithCancel(t.Context())

	var loops sync.WaitGroup

	loops.Go(func() { rig.eng.Run(ctx) })
	t.Cleanup(func() {
		cancel()
		loops.Wait()
	})

	return rig
}

func (r *vetoRig) submit(t *testing.T, doc string) {
	t.Helper()

	r.rev++

	next := viewContent(t, doc)
	next.Generation = r.rev
	r.eng.Submit(revision(next, r.rev))

	_, err := r.eng.Await(t.Context(), r.rev)
	require.NoError(t, err)
}

func (r *vetoRig) view() *segmentruntime.View {
	return r.holder.Load().FlagSets["a"].Segments.View
}

// A candidate that the BeforeSwap hook refuses was built, its segments prepared: the objects that serve keep their
// entries, options, breaker and version, and the next candidate that is accepted replaces them.
func TestLifetime_AVetoedSwapChangesNothing(t *testing.T) {
	t.Parallel()

	source := lifeSource()
	rig := startVetoRig(t, &memBinder{source: source})

	const current = "    lru: {ttl: 1m}\n" + lifeV1

	rig.submit(t, lifeDoc(lifeSeg(segLRUA, current), lifeSeg(segLRUB, current)))

	live := rig.view()
	askOne(t, live, source, segLRUA)
	askOne(t, live, source, segLRUB)

	source.Fail(segmenttest.OpContains, errLifeStore)
	missOne(live, segLRUA)
	source.Fail(segmenttest.OpContains, nil)

	before := liveState(live)
	require.Equal(t, 1, before[segLRUA].Failures)

	rig.veto.Store(true)
	rig.submit(t, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 2m}\n"+lifeV1), lifeSeg(segLRUB, current)))

	require.EqualValues(t, 1, rig.vetoed.Load(), "the candidate was built and refused")
	assert.Same(t, live, rig.view(), "the running generation is still the first one")
	assert.Equal(t, before, liveState(live))
	assert.Equal(t, 0, askOne(t, live, source, segLRUA), "the cached entry still answers")

	rig.veto.Store(false)
	rig.submit(t, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 2m}\n"+lifeV1), lifeSeg(segLRUB, current)))

	after := liveState(rig.view())
	assert.Equal(t, 2*time.Minute, after[segLRUA].TTL)
	assert.Zero(t, after[segLRUA].Entries, "an accepted candidate gives the changed segment a new object")
	assert.Equal(t, 1, after[segLRUB].Entries, "the neighbour keeps its entries")
}

func (b *freshBinder) Bind(
	string, []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	source := lifeSource()

	b.mu.Lock()
	b.sources = append(b.sources, source)
	b.mu.Unlock()

	return &segmentruntime.Binding{Provider: source, Versioner: source, Source: source}, nil
}

func (b *freshBinder) latest() *segmenttest.MemorySource {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.sources[len(b.sources)-1]
}

// A segment whose definition changed (its key layout) is served by the store that the new generation bound, and the
// segment that did not change keeps the one of its object.
func TestLifetime_AChangedSegmentIsServedByTheNewProvider(t *testing.T) {
	t.Parallel()

	binder := &freshBinder{}
	builder := viewBuilderWith(t, lifeEnv(binder))
	both := func(keyA string) string {
		return lifeDoc(lifeSeg(segLRUA, keyA+"    lru: {ttl: 1m}\n"), lifeSeg(segLRUB, "    lru: {ttl: 1m}\n"))
	}

	first := buildAndCommit(t, builder, viewContent(t, both(""))).Runtime.FlagSets["a"].Segments.View
	oldSource := binder.latest()

	askOne(t, first, oldSource, segLRUA)
	askOne(t, first, oldSource, segLRUB)
	require.Equal(t, 2, oldSource.Calls(segmenttest.OpContains))

	next := buildAndCommit(t, builder, revisionContent(t, 2, both("    key: other\n"))).Runtime.FlagSets["a"].Segments.View
	newSource := binder.latest()

	require.NotSame(t, oldSource, newSource)

	assert.Equal(t, 1, askOne(t, next, newSource, segLRUA), "the changed segment asks the new store")
	assert.Equal(t, 0, askOne(t, next, newSource, segLRUB), "the neighbour answers from its entries")
	assert.Equal(t, 2, oldSource.Calls(segmenttest.OpContains), "the old store is not asked again")
}

func (b *layoutBinder) Bind(
	connection string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	binding, err := b.inner.Bind(connection, defs)
	if err != nil {
		return nil, err
	}

	binding.LookupLayout = b.layout

	return binding, nil
}

// An omitted layout is the layout that the store binds (the set on Redis and Valkey, the keys on DynamoDB): writing
// that layout out keeps the object and its cache, and any change of the effective layout drops it.
func TestLifetime_AnOmittedLayoutIsTheLayoutOfTheStore(t *testing.T) {
	t.Parallel()

	const (
		setText  = "    layout: set\n"
		keysText = "    layout: keys\n"
	)

	tests := []struct {
		name      string
		store     segment.Layout
		next      string
		wantEmpty bool
	}{
		{name: "valkey: omitted to set", store: "", next: setText},
		{name: "valkey: omitted to keys", store: "", next: keysText, wantEmpty: true},
		{name: "valkey, set named: omitted to keys", store: segment.LayoutSet, next: keysText, wantEmpty: true},
		{name: "dynamodb: omitted to keys", store: segment.LayoutKeys, next: keysText},
		{name: "dynamodb: omitted to set", store: segment.LayoutKeys, next: setText, wantEmpty: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lifeSource()
			binder := &layoutBinder{inner: &memBinder{source: source}, layout: tt.store}
			builder := viewBuilderWith(t, lifeEnv(binder))

			view := buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, lifeV1)))).
				Runtime.FlagSets["a"].Segments.View
			askOne(t, view, source, segLRUA)

			status := buildAndCommit(t, builder, revisionContent(t, 2, lifeDoc(lifeSeg(segLRUA, lifeV1+tt.next)))).
				Runtime.FlagSets["a"].Segments.View.LookupStatus()[segLRUA]

			want := 1
			if tt.wantEmpty {
				want = 0
			}

			assert.Equal(t, want, status.Entries, "entries")
		})
	}
}

func (b *seenBinder) Bind(
	connection string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	for i := range defs {
		b.max.Store(max(b.max.Load(), int64(defs[i].MaxIDBytes)))
	}

	return b.inner.Bind(connection, defs)
}

// segments.resolver.maxIdBytes comes down to the store in the bind call, so that a store with a limit of its own takes
// the one of the setting.
func TestLifetime_TheIDLimitIsGivenToTheStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		set  *int
		name string
		want int64
	}{
		{name: "not set", want: 0},
		{name: "raised", set: new(1024), want: 1024},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			binder := &seenBinder{inner: &memBinder{source: lifeSource()}}
			env := lifeEnv(binder)
			env.Resolver.MaxIDBytes = tt.set
			builder := viewBuilderWith(t, env)

			buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, lifeV1))))

			assert.Equal(t, tt.want, binder.max.Load())
		})
	}
}
