package segmentruntime_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	segLifeC   = "life-c"
	lifeLookup = "    connection: audiences\n    mode: lookup\n"
	lifeV1     = "    version: {value: v1}\n"
	carol      = "carol"
)

var errLifeStore = errors.New("the store failed")

// lifeSeg is the lookup segment of the given name with the given lines after its mode.
func lifeSeg(name, extra string) string {
	return "  - name: " + name + "\n" + lifeLookup + extra
}

func lifeDoc(segs ...string) string {
	out := segHeader
	for _, seg := range segs {
		out += seg
	}

	return out
}

func lifeSource() *segmenttest.MemorySource {
	return segmenttest.NewMemorySource(map[string][]string{
		segLRUA: {memberAlice, memberBob}, segLRUB: {memberAlice, memberBob}, segLifeC: {memberAlice, memberBob},
	})
}

func lifeEnv(binder segmentruntime.Binder) *segmentruntime.Env {
	failures := 3

	return &segmentruntime.Env{
		Binder:   binder,
		Resolver: &bootstrap.SegmentResolver{Default: bootstrap.SegmentTuning{BreakerFailures: &failures}},
	}
}

// missOne asks for an id that no cache has, and ignores the answer: a failing store makes it a failed call.
func missOne(view *segmentruntime.View, name string) {
	lookups := []segment.Lookup{{Segment: name, ID: carol}}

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
	_ string, _ segment.MissingKey, _ []segmentruntime.BoundDefinition,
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

// Lookups run while the segments are reloaded over and over (a ttl that changes every time, a neighbour that comes and
// goes): the race detector sees nothing, and every answer is right. The objects that are dropped leave no goroutine.
func TestLifetime_ReloadsWhileLookupsRun(t *testing.T) {
	t.Parallel()

	const reloads = 3000

	source := lifeSource()
	builder := viewBuilderWith(t, lifeEnv(&memBinder{source: source}))

	live := newLiveView(buildAndCommit(t, builder, viewContent(t, lifeDoc(lifeSeg(segLRUA, "    lru: {ttl: 1m}\n")))).
		Runtime.FlagSets["a"].Segments.View)

	before := runtime.NumGoroutine()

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

	for range 100_000 {
		if runtime.NumGoroutine() <= before {
			return
		}

		runtime.Gosched()
	}

	assert.LessOrEqual(t, runtime.NumGoroutine(), before, "a dropped object leaves no goroutine")
}

// liveView is the view that the lookups use: the reload swaps it, as the engine swaps its runtime.
type liveView struct {
	mu   sync.RWMutex
	view *segmentruntime.View
}

func newLiveView(view *segmentruntime.View) *liveView { return &liveView{view: view} }

func (l *liveView) get() *segmentruntime.View {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.view
}

func (l *liveView) set(view *segmentruntime.View) {
	l.mu.Lock()
	l.view = view
	l.mu.Unlock()
}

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
