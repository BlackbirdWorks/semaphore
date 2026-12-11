package dynamosegment_test

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	cacheTTL    = 30 * time.Second
	negativeTTL = 5 * time.Second
)

// stepClock is the clock of one resolver: it moves only when the test advances it.
type stepClock struct {
	now time.Time
	mu  sync.Mutex
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *stepClock) advance(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(by)
}

// calls is the number of BatchGetItem requests that the fake received.
func (f *fakeClient) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.batches)
}

// setMetaVersion writes the metadata item of the segment with the version, as the writer does.
func (f *fakeClient) setMetaVersion(name string, version int) {
	f.meta(name, attrs{
		dynamoproto.AttrVersion:   num(version),
		dynamoproto.AttrUpdatedAt: &types.AttributeValueMemberN{Value: strconv.Itoa(1_796_000_000_000 + version)},
	})
}

// testRig is a resolver over the provider over the fake table.
type testRig struct {
	fake  *fakeClient
	prov  *dynamosegment.Provider
	res   *resolver.Resolver
	clock *stepClock
}

func newRig(
	t *testing.T,
	segs map[string]dynamosegment.SegmentOptions,
	opts map[string]resolver.SegmentOptions,
) *testRig {
	t.Helper()

	fake := newFake()
	prov, err := dynamosegment.New(
		fake,
		&dynamosegment.Options{Table: testTable, Segments: segs, LookupTimeout: time.Minute, Wait: noWait},
	)
	require.NoError(t, err)

	clk := &stepClock{now: clocktest.Instant()}
	res, err := resolver.New(prov, &resolver.Options{Segments: opts, Now: clk.Now})
	require.NoError(t, err)

	return &testRig{fake: fake, prov: prov, res: res, clock: clk}
}

func (r *testRig) ask(t *testing.T, name string, ids ...string) []segment.State {
	t.Helper()

	lookups := make([]segment.Lookup, len(ids))
	for i, id := range ids {
		lookups[i] = segment.Lookup{Segment: name, ID: id}
	}

	require.NoError(t, r.res.Contains(t.Context(), lookups))

	return states(lookups)
}

func TestResolver_OverTheProvider_Cache(t *testing.T) {
	t.Parallel()

	for _, layout := range []dynamosegment.Layout{dynamosegment.LayoutKeys, dynamosegment.LayoutSet} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()

			segs := map[string]dynamosegment.SegmentOptions{segVIP: {Layout: layout}}
			rig := newRig(t, segs, map[string]resolver.SegmentOptions{segVIP: {Identity: "v"}})

			if layout == dynamosegment.LayoutSet {
				rig.fake.set(segVIP, memAlice)
			} else {
				rig.fake.member(segVIP, memAlice)
			}

			steps := []struct {
				name      string
				ids       []string
				want      []segment.State
				advance   time.Duration
				wantCalls int
			}{
				{name: "first evaluation: one call for both ids", ids: []string{memAlice, memBob},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 1},
				{name: "hits make no call, the negative answer too", ids: []string{memAlice, memBob},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 1},
				{name: "the negative answer expires first", advance: negativeTTL, ids: []string{memAlice, memBob},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 2},
				{name: "then the positive one", advance: cacheTTL, ids: []string{memAlice, memBob},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 3},
			}

			for _, step := range steps {
				rig.clock.advance(step.advance)

				assert.Equal(t, step.want, rig.ask(t, segVIP, step.ids...), step.name)
				assert.Equal(t, step.wantCalls, rig.fake.calls(), step.name+": requests")
			}
		})
	}
}

// A failed call is Unknown and is never cached: the next evaluation asks again and gets the answer of the store.
func TestResolver_OverTheProvider_FailureIsNeverCached(t *testing.T) {
	t.Parallel()

	for _, layout := range []dynamosegment.Layout{dynamosegment.LayoutKeys, dynamosegment.LayoutSet} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()

			segs := map[string]dynamosegment.SegmentOptions{segVIP: {Layout: layout}}
			rig := newRig(t, segs, map[string]resolver.SegmentOptions{segVIP: {Identity: "v"}})

			if layout == dynamosegment.LayoutSet {
				rig.fake.set(segVIP, memAlice)
			} else {
				rig.fake.member(segVIP, memAlice)
			}

			rig.fake.Fail()

			lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}

			require.Error(t, rig.res.Contains(t.Context(), lookups))
			assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))

			rig.fake.Heal()

			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segVIP, memAlice))
		})
	}
}

// All the lookups of one evaluation are one request, whatever the number of segments and their layouts.
func TestResolver_OverTheProvider_OneRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		segments int
	}{
		{name: "one segment", segments: 1},
		{name: "three segments", segments: 3},
		{name: "ten segments", segments: 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			segs := map[string]dynamosegment.SegmentOptions{}
			opts := map[string]resolver.SegmentOptions{}
			fake := newFake()

			var lookups []segment.Lookup

			for i := range tt.segments {
				name := "seg" + strconv.Itoa(i)
				layout := dynamosegment.LayoutKeys

				if i%2 == 1 {
					layout = dynamosegment.LayoutSet

					fake.set(name, memAlice)
				} else {
					fake.member(name, memAlice)
				}

				segs[name] = dynamosegment.SegmentOptions{Layout: layout}
				opts[name] = resolver.SegmentOptions{Identity: name}
				lookups = append(lookups, segment.Lookup{Segment: name, ID: memAlice})
			}

			prov, err := dynamosegment.New(
				fake,
				&dynamosegment.Options{Table: testTable, Segments: segs, LookupTimeout: time.Minute, Wait: noWait},
			)
			require.NoError(t, err)

			res, err := resolver.New(prov, &resolver.Options{Segments: opts})
			require.NoError(t, err)

			require.NoError(t, res.Contains(t.Context(), lookups))

			want := make([]segment.State, tt.segments)
			for i := range want {
				want[i] = segment.Member
			}

			assert.Equal(t, want, states(lookups))
			assert.Equal(t, 1, fake.calls(), "one BatchGetItem for every segment")
		})
	}
}

// The metadata of the writer is the version of a segment that declares none: a new token drops the cached answers of
// that segment only, and a hand-managed segment, a failed read and a declared version key drop nothing.
func TestResolver_OverTheProvider_FollowsTheMetadata(t *testing.T) {
	t.Parallel()

	for _, layout := range []dynamosegment.Layout{dynamosegment.LayoutKeys, dynamosegment.LayoutSet} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()

			segs := map[string]dynamosegment.SegmentOptions{
				segVIP:   {Layout: layout, MetaVersion: true},
				segOther: {Layout: layout, MetaVersion: true},
				segKeyed: {Layout: layout, VersionKey: "ver#keyed"},
			}
			opts := map[string]resolver.SegmentOptions{
				segVIP: {Versioned: true}, segOther: {Versioned: true}, segKeyed: {Versioned: true},
			}
			rig := newRig(t, segs, opts)
			write := func(name string, ids ...string) {
				if layout == dynamosegment.LayoutSet {
					rig.fake.remove(dynamoproto.MetaPK(name), dynamoproto.SKSet)
					rig.fake.set(name, ids...)

					return
				}

				for _, id := range ids {
					rig.fake.member(name, id)
				}
			}
			refresh := func() error {
				meta := rig.prov.RefreshMeta(t.Context())
				require.NoError(t, meta)

				return rig.res.RefreshVersions(t.Context(), rig.prov)
			}

			write(segOther, memAlice)
			write(segKeyed, memAlice)
			rig.fake.put("ver#keyed", dynamoproto.SKMeta, attrs{dynamoproto.AttrVersion: num(1)})

			// no metadata item: nothing follows, nothing fails
			require.NoError(t, refresh())
			assert.Equal(t, []segment.State{segment.NotMember}, rig.ask(t, segVIP, memBob))
			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segOther, memAlice))
			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segKeyed, memAlice))

			base := rig.fake.calls()

			write(segVIP, memBob)
			rig.fake.setMetaVersion(segVIP, 1)
			rig.fake.setMetaVersion(segOther, 1)
			rig.fake.setMetaVersion(segKeyed, 9) // ignored: the definition declares its key

			require.NoError(t, refresh())
			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segVIP, memBob), "the writer's change is seen")
			assert.Equal(
				t, base+3, rig.fake.calls(),
				"the metadata read, the version item of the keyed one, one call for the dropped segment",
			)

			before := rig.fake.calls()

			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segKeyed, memAlice))
			assert.Equal(t, before, rig.fake.calls(), "a declared key wins: no drop for a metadata change")

			// a burst of writes that one read sees is one drop
			for version := 2; version < 10; version++ {
				rig.fake.setMetaVersion(segVIP, version)
			}

			require.NoError(t, refresh())

			before = rig.fake.calls()
			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segVIP, memBob))
			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segVIP, memBob))
			assert.Equal(t, before+1, rig.fake.calls(), "one call for the first ask, the second is a hit")

			// a failed read drops nothing
			rig.fake.setMetaVersion(segVIP, 20)
			rig.fake.Fail()
			require.Error(t, rig.prov.RefreshMeta(t.Context()))
			require.Error(t, rig.res.RefreshVersions(t.Context(), rig.prov))
			rig.fake.Heal()

			before = rig.fake.calls()
			assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segVIP, memBob))
			assert.Equal(t, before, rig.fake.calls(), "the answer came from the cache")
		})
	}
}

// A segment of the set layout that is held whole is dropped by a new token and read again at the next step.
func TestResolver_OverTheProvider_HeldSet(t *testing.T) {
	t.Parallel()

	segs := map[string]dynamosegment.SegmentOptions{segVIP: {Layout: dynamosegment.LayoutSet, MetaVersion: true}}
	rig := newRig(t, segs, map[string]resolver.SegmentOptions{segVIP: {Versioned: true, Hold: true}})
	rig.fake.set(segVIP, memAlice)
	rig.fake.setMetaVersion(segVIP, 1)

	require.NoError(t, rig.prov.RefreshMeta(t.Context()))
	require.NoError(t, rig.res.RefreshVersions(t.Context(), rig.prov))
	require.NoError(t, rig.res.RefreshHeld(t.Context(), rig.clock.Now(), rig.prov, rig.prov))

	assert.True(t, rig.res.Status().Segments[segVIP].Held, "held whole")

	before := rig.fake.calls()

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, rig.ask(t, segVIP, memAlice, memBob))
	assert.Equal(t, before, rig.fake.calls(), "answered locally, no BatchGetItem")

	rig.fake.set(segVIP, memAlice, memBob)
	rig.fake.setMetaVersion(segVIP, 2)

	require.NoError(t, rig.prov.RefreshMeta(t.Context()))
	require.NoError(t, rig.res.RefreshVersions(t.Context(), rig.prov))
	assert.False(t, rig.res.Status().Segments[segVIP].Held, "dropped by the new token")

	require.NoError(t, rig.res.RefreshHeld(t.Context(), rig.clock.Now(), rig.prov, rig.prov))
	assert.True(t, rig.res.Status().Segments[segVIP].Held, "read again")
	assert.Equal(t, []segment.State{segment.Member, segment.Member}, rig.ask(t, segVIP, memAlice, memBob))
}

// A keys segment is never held: its size says that it is too large, and the members are not listed.
func TestResolver_OverTheProvider_KeysIsNeverHeld(t *testing.T) {
	t.Parallel()

	segs := map[string]dynamosegment.SegmentOptions{segVIP: {Layout: dynamosegment.LayoutKeys}}
	rig := newRig(t, segs, map[string]resolver.SegmentOptions{segVIP: {Hold: true}})
	rig.fake.member(segVIP, memAlice)

	require.NoError(t, rig.res.RefreshHeld(t.Context(), rig.clock.Now(), rig.prov, rig.prov))
	assert.False(t, rig.res.Status().Segments[segVIP].Held)
	assert.Equal(t, []segment.State{segment.Member}, rig.ask(t, segVIP, memAlice))
	assert.Equal(t, 1, rig.fake.calls())
}
