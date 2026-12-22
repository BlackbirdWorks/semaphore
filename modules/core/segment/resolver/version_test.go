package resolver_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const segAlphaName = "alpha"

// gated is a provider whose call waits for the test.
type gated struct {
	segment.NoCapabilities

	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	calls   int
}

// slowVersioner waits inside Version until the test releases it, then returns its token.
type slowVersioner struct {
	started chan struct{}
	release chan struct{}
	token   string
}

// heldVersions is a versioner whose read waits for the test and answers a fixed token.
type heldVersions struct {
	entered chan struct{}
	release chan struct{}
	token   string
}

// budgetVersioner hangs every read until its context ends and cancels the pass once budget reads have started, as a
// store whose reads time out does: the rest of the pass is cut short.
type budgetVersioner struct {
	cancel context.CancelFunc
	seen   map[string]int
	budget int
	calls  int
	mu     sync.Mutex
}

// recordingVersioner answers at once and writes down the names it is asked for, in order. When a limit is set, the
// pass is cancelled by the read that reaches it, so that the pass is cut short as one whose budget ran out.
type recordingVersioner struct {
	cancel context.CancelFunc
	asked  []string
	limit  int
}

type hookVersioner struct {
	onVersion func(name string)
	token     string
	asked     []string
	mu        sync.Mutex
}

func versioned(t *testing.T, src segment.Provider, names ...string) *resolver.Resolver {
	t.Helper()

	opts := &resolver.Options{Segments: map[string]resolver.SegmentOptions{}}
	for _, name := range names {
		opts.Segments[name] = resolver.SegmentOptions{Versioned: true}
	}

	res, err := resolver.New(src, opts)
	require.NoError(t, err)

	return res
}

func ask(t *testing.T, res *resolver.Resolver) segment.State {
	t.Helper()

	lookups := []segment.Lookup{{Segment: segAlphaName, ID: "a"}}
	require.NoError(t, res.Contains(context.Background(), lookups))

	return lookups[0].State
}

func TestWithoutAVersionOnlyTheTTLApplies(t *testing.T) {
	t.Parallel()

	src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"a"}})
	res := versioned(t, src)

	assert.Equal(t, segment.Member, ask(t, res))
	assert.Equal(t, segment.Member, ask(t, res))
	assert.Equal(t, 1, src.Calls(segmenttest.OpContains), "the second answer came from the cache")
	assert.Empty(t, res.Status().Segments[segAlphaName].Version)
}

func TestSetVersionMakesOldEntriesMisses(t *testing.T) {
	t.Parallel()

	src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"a"}})
	res := versioned(t, src, segAlphaName)

	assert.Equal(t, segment.Member, ask(t, res))
	assert.False(t, res.SetVersion(segAlphaName, ""), "the same version changes nothing")
	assert.Equal(t, segment.Member, ask(t, res))
	assert.Equal(t, 1, src.Calls(segmenttest.OpContains), "same version: a hit")

	assert.True(t, res.SetVersion(segAlphaName, "v2"))
	assert.Equal(t, 1, res.Status().Segments[segAlphaName].Entries, "no flush: the old entry is still there")

	src.Set(segAlphaName, []string{"b"})

	assert.Equal(t, segment.NotMember, ask(t, res), "another version: the store is asked again")
	assert.Equal(t, 2, src.Calls(segmenttest.OpContains))
	assert.Equal(t, segment.NotMember, ask(t, res), "the new answer is cached under v2")
	assert.Equal(t, 2, src.Calls(segmenttest.OpContains))
	assert.Equal(t, 1, res.Status().Segments[segAlphaName].Entries, "the entry was replaced, not added")
	assert.Equal(t, "v2", res.Status().Segments[segAlphaName].Version)

	assert.True(t, res.SetVersion(segAlphaName, ""), "back to the first token is a change too")
	assert.Equal(t, segment.NotMember, ask(t, res))
	assert.Equal(t, 3, src.Calls(segmenttest.OpContains), "an entry of v2 is a miss under the old token")
}

func TestSetVersionIgnoresWhatItDoesNotKnow(t *testing.T) {
	t.Parallel()

	res := versioned(t, segmenttest.NewMemorySource(nil), segAlphaName)
	assert.False(t, res.SetVersion("ghost", "v1"))

	uncached, err := resolver.New(segmenttest.NewMemorySource(nil), &resolver.Options{
		Segments: map[string]resolver.SegmentOptions{segAlphaName: {NoCache: true, Versioned: true}},
	})
	require.NoError(t, err)
	assert.False(t, uncached.SetVersion(segAlphaName, "v1"), "no cache, nothing to stamp")
}

func TestRefreshVersionsAsksOnlyVersionedSegments(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"a"}, segBeta: {"b"}, "gamma": {"c"}})
	opts := &resolver.Options{Segments: map[string]resolver.SegmentOptions{
		segAlphaName: {Versioned: true}, segBeta: {}, "gamma": {Versioned: true},
	}}

	res, err := resolver.New(src, opts)
	require.NoError(t, err)

	src.PinVersion(segAlphaName, "a7")
	src.PinVersion(segBeta, "b7")

	require.NoError(t, res.RefreshVersions(ctx, src))

	segs := res.Status().Segments
	assert.Equal(t, "a7", segs[segAlphaName].Version)
	assert.Empty(t, segs[segBeta].Version, "beta is not versioned")
	assert.Equal(t, 2, src.Calls(segmenttest.OpVersion), "alpha and gamma only")
}

func TestRefreshVersionsKeepsTheVersionOnFailure(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"a"}, segBeta: {"b"}})
	res := versioned(t, src, segAlphaName, segBeta)

	src.PinVersion(segAlphaName, "a1")
	require.NoError(t, res.RefreshVersions(ctx, src))
	assert.Equal(t, segment.Member, ask(t, res))

	src.Fail(segmenttest.OpVersion, assert.AnError)

	err := res.RefreshVersions(ctx, src)
	require.ErrorIs(t, err, assert.AnError)
	require.ErrorContains(t, err, `segment "alpha" version`)
	require.ErrorContains(t, err, `segment "beta" version`, "one failure does not stop the step")
	assert.Equal(t, "a1", res.Status().Segments[segAlphaName].Version, "the version stays: the TTL is the fallback")
	assert.Equal(t, segment.Member, ask(t, res))
	assert.Equal(t, 1, src.Calls(segmenttest.OpContains), "still a hit")

	src.Fail(segmenttest.OpVersion, nil)

	ended, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, res.RefreshVersions(ended, src), context.Canceled)
}

func (g *gated) Contains(_ context.Context, lookups []segment.Lookup) error {
	g.mu.Lock()
	g.calls++
	first := g.calls == 1
	g.mu.Unlock()

	if first {
		close(g.started)
		<-g.release
	}

	for i := range lookups {
		lookups[i].State = segment.Member
	}

	return nil
}

func TestAnAnswerFetchedUnderAnOldVersionIsNotCached(t *testing.T) {
	t.Parallel()

	prov := &gated{started: make(chan struct{}), release: make(chan struct{})}
	res := versioned(t, prov, segAlphaName)

	var (
		wait sync.WaitGroup
		got  segment.State
	)

	wait.Go(func() {
		lookups := []segment.Lookup{{Segment: segAlphaName, ID: "a"}}
		assert.NoError(t, res.Contains(context.Background(), lookups))

		got = lookups[0].State
	})

	<-prov.started
	assert.True(t, res.SetVersion(segAlphaName, "v2"), "the version moves while the call is in flight")
	close(prov.release)
	wait.Wait()

	assert.Equal(t, segment.Member, got, "the caller of the call still gets its answer")
	assert.Equal(t, 0, res.Status().Segments[segAlphaName].Entries, "but it is not cached under the new version")
	assert.Equal(t, segment.Member, ask(t, res))
	assert.Equal(t, 2, prov.calls)
}

func TestAReturnToAnEarlierVersionDoesNotReviveItsEntries(t *testing.T) {
	t.Parallel()

	src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"a"}})
	res := versioned(t, src, segAlphaName)

	res.SetVersion(segAlphaName, "A")
	assert.Equal(t, segment.Member, ask(t, res), "cached under A")

	assert.True(t, res.SetVersion(segAlphaName, "B"), "no lookup under B")
	src.Set(segAlphaName, []string{"other"})
	assert.True(t, res.SetVersion(segAlphaName, "A"), "back to A is a new generation")

	assert.Equal(t, segment.NotMember, ask(t, res), "the entry of the first A is a miss, the store says not a member")
	assert.Equal(t, 2, src.Calls(segmenttest.OpContains))
}

func (s *slowVersioner) Version(context.Context, string) (string, error) {
	close(s.started)
	<-s.release

	return s.token, nil
}

func TestANewerVersionSetDuringARefreshWins(t *testing.T) {
	t.Parallel()

	res := versioned(t, segmenttest.NewMemorySource(nil), segAlphaName)
	slow := &slowVersioner{started: make(chan struct{}), release: make(chan struct{}), token: "stale"}

	var (
		wait sync.WaitGroup
		got  error
	)

	wait.Go(func() { got = res.RefreshVersions(context.Background(), slow) })

	<-slow.started
	assert.True(t, res.SetVersion(segAlphaName, "pushed"))
	close(slow.release)
	wait.Wait()

	require.NoError(t, got)
	assert.Equal(
		t,
		"pushed",
		res.Status().Segments[segAlphaName].Version,
		"the version read before the push is dropped",
	)
}

func TestRefreshVersionsIsAdmittedLikeALookup(t *testing.T) {
	t.Parallel()

	src := segmenttest.NewMemorySource(nil)
	res := versioned(t, src, segAlphaName)
	slow := &slowVersioner{started: make(chan struct{}), release: make(chan struct{}), token: "v1"}

	var (
		wait sync.WaitGroup
		got  error
	)

	wait.Go(func() { got = res.RefreshVersions(context.Background(), slow) })

	<-slow.started

	ended, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(
		t,
		res.Shutdown(ended),
		resolver.ErrShutdown,
		"shutdown waits for the step in flight, bounded by its context",
	)

	require.ErrorIs(
		t,
		res.RefreshVersions(context.Background(), src),
		resolver.ErrClosed,
		"refused once shutdown started",
	)
	assert.Equal(t, 0, src.Calls(segmenttest.OpVersion), "the refused step did not reach the versioner")

	close(slow.release)
	wait.Wait()
	require.NoError(t, got)
	require.NoError(t, res.Shutdown(context.Background()), "nothing in flight any more")
}

func (h heldVersions) Version(context.Context, string) (string, error) {
	h.entered <- struct{}{}

	<-h.release

	return h.token, nil
}

// A version that was read for the definition of a segment before a reload is not installed on the object that the
// reload made: the new object has no version until a read that started after it.
func TestRefreshVersionsDropsATokenReadForAReplacedObject(t *testing.T) {
	t.Parallel()

	res := newResolver(t, segmenttest.NewMemorySource(nil), &resolver.Options{
		Segments: map[string]resolver.SegmentOptions{segAlphaName: {Versioned: true, Identity: "old"}},
	})
	held := heldVersions{entered: make(chan struct{}), release: make(chan struct{}), token: "OLD"}
	done := make(chan error, 1)

	go func() { done <- res.RefreshVersions(context.Background(), held) }()

	<-held.entered // the read of the old definition is in the store

	apply, err := res.PrepareReconfigure(nil, map[string]resolver.SegmentOptions{
		segAlphaName: {Versioned: true, Identity: "new"},
	})
	require.NoError(t, err)
	apply()

	close(held.release)
	require.NoError(t, <-done)

	assert.Empty(t, res.Status().Segments[segAlphaName].Version, "the token of the old definition is dropped")
}

func (v *budgetVersioner) Version(ctx context.Context, name string) (string, error) {
	v.mu.Lock()
	v.seen[name]++
	v.calls++

	if v.calls%v.budget == 0 {
		v.cancel()
	}

	v.mu.Unlock()

	<-ctx.Done()

	return "", fmt.Errorf("version of %s: %w", name, ctx.Err())
}

func TestRefreshVersionsCutShortStillReachesEveryName(t *testing.T) {
	t.Parallel()

	names := []string{"a", "b", "c", "d", "e"}
	src := segmenttest.NewMemorySource(map[string][]string{"a": {"1"}, "b": {"1"}, "c": {"1"}, "d": {"1"}, "e": {"1"}})
	res := versioned(t, src, names...)
	vers := &budgetVersioner{seen: map[string]int{}, budget: 2}

	for range names {
		ctx, cancel := context.WithCancel(context.Background())
		vers.cancel = cancel

		require.Error(t, res.RefreshVersions(ctx, vers))
		cancel()
	}

	for _, name := range names {
		assert.Positive(t, vers.seen[name], "%s was never attempted: the same first names took every pass", name)
	}
}

func (v *recordingVersioner) Version(_ context.Context, name string) (string, error) {
	v.asked = append(v.asked, name)

	if v.limit > 0 && len(v.asked) == v.limit {
		v.cancel()
	}

	return "", nil
}

// A pass starts at the successor of the name that the previous pass attempted last, and a pass reads every name once.
func TestRefreshVersions_Order(t *testing.T) {
	t.Parallel()

	type step struct {
		keep  []string // the segments after a reload before the pass; nil: no reload
		want  []string
		limit int // reads before the pass is cut short; 0: the pass runs to its end
	}

	all := []string{"a", "b", "c", "d", "e"}

	tests := []struct {
		name  string
		names []string
		steps []step
	}{
		{
			name: "cut-short passes continue after the last attempted name", names: all,
			steps: []step{
				{limit: 2, want: []string{"a", "b"}},
				{limit: 2, want: []string{"c", "d"}},
				{limit: 2, want: []string{"e", "a"}},
				{limit: 2, want: []string{"b", "c"}},
			},
		},
		{
			name: "one name", names: []string{"a"},
			steps: []step{{limit: 1, want: []string{"a"}}, {want: []string{"a"}}, {limit: 1, want: []string{"a"}}},
		},
		{
			name: "after a pass that completes the next pass reads every name once", names: all,
			steps: []step{
				{want: []string{"a", "b", "c", "d", "e"}},
				{want: []string{"a", "b", "c", "d", "e"}},
			},
		},
		{
			name: "a complete pass after a cut-short one starts at the successor", names: all,
			steps: []step{
				{limit: 2, want: []string{"a", "b"}},
				{want: []string{"c", "d", "e", "a", "b"}},
				{want: []string{"c", "d", "e", "a", "b"}},
			},
		},
		{
			name: "the cursor name is removed: the pass resumes at its successor", names: all,
			steps: []step{
				{limit: 2, want: []string{"a", "b"}},
				{keep: []string{"a", "c", "d", "e"}, want: []string{"c", "d", "e", "a"}},
			},
		},
		{
			name: "the successor is removed: the pass resumes at the next one", names: all,
			steps: []step{
				{limit: 2, want: []string{"a", "b"}},
				{keep: []string{"a", "b", "d", "e"}, want: []string{"d", "e", "a", "b"}},
			},
		},
		{
			name: "the cursor name is the last one and is removed", names: all,
			steps: []step{
				{limit: 5, want: []string{"a", "b", "c", "d", "e"}},
				{keep: []string{"a", "b", "c", "d"}, want: []string{"a", "b", "c", "d"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			res := versioned(t, segmenttest.NewMemorySource(nil), tt.names...)

			for index, step := range tt.steps {
				if step.keep != nil {
					segments := map[string]resolver.SegmentOptions{}
					for _, name := range step.keep {
						segments[name] = resolver.SegmentOptions{Versioned: true}
					}

					apply, err := res.PrepareReconfigure(nil, segments)
					require.NoError(t, err)
					apply()
				}

				ctx, cancel := context.WithCancel(context.Background())
				vers := &recordingVersioner{cancel: cancel, limit: step.limit}

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = res.RefreshVersions(ctx, vers)

				cancel()

				assert.Equal(t, step.want, vers.asked, "pass %d", index+1)
			}
		})
	}
}

func TestRefreshVersions_ReportsAllSkippedOnCancel(t *testing.T) {
	t.Parallel()

	src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"1"}, segBeta: {"1"}, segGamma: {"1"}})
	res := versioned(t, src, segAlphaName, segBeta, segGamma)

	ctx, cancel := context.WithCancel(t.Context())
	vers := &recordingVersioner{cancel: cancel, limit: 1}

	err := res.RefreshVersions(ctx, vers)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, `segment "beta":`)
	require.ErrorContains(t, err, `segment "gamma":`)
}

func (v *hookVersioner) Version(_ context.Context, name string) (string, error) {
	v.mu.Lock()
	v.asked = append(v.asked, name)
	v.mu.Unlock()

	if v.onVersion != nil {
		v.onVersion(name)
	}

	return v.token, nil
}

func TestRefreshVersions_SkipsRemovedOrReplacedSegmentMidPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		nextSegments func() map[string]resolver.SegmentOptions
		name         string
		wantBetaTok  string
	}{
		{
			name: "replaced segment is deferred to new binding",
			nextSegments: func() map[string]resolver.SegmentOptions {
				return map[string]resolver.SegmentOptions{
					segAlphaName: {Versioned: true},
					segBeta:      {Identity: "v2", Versioned: true},
				}
			},
			wantBetaTok: "",
		},
		{
			name: "removed segment is skipped",
			nextSegments: func() map[string]resolver.SegmentOptions {
				return map[string]resolver.SegmentOptions{
					segAlphaName: {Versioned: true},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"1"}, segBeta: {"1"}})
			res := versioned(t, src, segAlphaName, segBeta)

			var replaced sync.Once

			vers := &hookVersioner{
				token: testsecret.Decode("di1vbGQtYmluZGluZw=="),
				onVersion: func(name string) {
					if name != segAlphaName {
						return
					}

					replaced.Do(func() {
						apply, err := res.PrepareReconfigure(nil, tt.nextSegments())
						require.NoError(t, err)
						apply()
					})
				},
			}

			require.NoError(t, res.RefreshVersions(t.Context(), vers))
			assert.Equal(t, []string{segAlphaName}, vers.asked)

			if tok, ok := res.Status().Segments[segBeta]; ok {
				assert.Equal(t, tt.wantBetaTok, tok.Version)
			}
		})
	}
}

// A version that was followed and is then gone (the writer's metadata was deleted or reset) is a change: the answers
// are dropped once. A segment that never had a version, and a second pass that finds it still gone, drop nothing; a
// failed read drops nothing.
func TestRefreshVersions_ADeletedVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fail        error
		name        string
		wantVersion string
		passes      int
		wantCalls   int
		follow      bool
	}{
		{
			name:        "followed, then gone: dropped once",
			follow:      true,
			passes:      3,
			fail:        segment.ErrNoVersion,
			wantCalls:   2,
			wantVersion: segment.AbsentVersion,
		},
		{name: "never followed: absent stays absent", passes: 3, fail: segment.ErrNoVersion, wantCalls: 1},
		{
			name:        "followed, then a failed read: nothing dropped",
			follow:      true,
			passes:      2,
			fail:        assert.AnError,
			wantCalls:   1,
			wantVersion: "a1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"a"}})
			res := versioned(t, src, segAlphaName)

			if tt.follow {
				src.PinVersion(segAlphaName, "a1")
				require.NoError(t, res.RefreshVersions(ctx, src))
			}

			assert.Equal(t, segment.Member, ask(t, res))

			src.Fail(segmenttest.OpVersion, tt.fail)

			for range tt.passes {
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = res.RefreshVersions(ctx, src)

				assert.Equal(t, segment.Member, ask(t, res))
			}

			assert.Equal(t, tt.wantCalls, src.Calls(segmenttest.OpContains))
			assert.Equal(t, tt.wantVersion, res.Status().Segments[segAlphaName].Version)
		})
	}
}

// A version that goes back (a restored table) is a change, never ignored.
func TestRefreshVersions_AVersionThatGoesDown(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := segmenttest.NewMemorySource(map[string][]string{segAlphaName: {"a"}})
	res := versioned(t, src, segAlphaName)

	src.PinVersion(segAlphaName, "m:9")
	require.NoError(t, res.RefreshVersions(ctx, src))
	assert.Equal(t, segment.Member, ask(t, res))

	src.PinVersion(segAlphaName, "m:4")
	require.NoError(t, res.RefreshVersions(ctx, src))
	assert.Equal(t, segment.Member, ask(t, res))
	assert.Equal(t, 2, src.Calls(segmenttest.OpContains), "the lower version dropped the answer")
	assert.Equal(t, "m:4", res.Status().Segments[segAlphaName].Version)
}
