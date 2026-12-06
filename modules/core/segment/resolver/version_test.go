package resolver_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const segAlphaName = "alpha"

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

// gated is a provider whose call waits for the test.
type gated struct {
	segment.NoCapabilities

	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	calls   int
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

// slowVersioner waits inside Version until the test releases it, then returns its token.
type slowVersioner struct {
	started chan struct{}
	release chan struct{}
	token   string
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

// heldVersions is a versioner whose read waits for the test and answers a fixed token.
type heldVersions struct {
	entered chan struct{}
	release chan struct{}
	token   string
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

// budgetVersioner hangs every read until its context ends and cancels the pass once budget reads have started, as a
// store whose reads time out does: the rest of the pass is cut short.
type budgetVersioner struct {
	cancel context.CancelFunc
	seen   map[string]int
	budget int
	calls  int
	mu     sync.Mutex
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
