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

// rig is a resolver over the provider over the fake table.
type rig struct {
	fake  *fakeClient
	prov  *dynamosegment.Provider
	res   *resolver.Resolver
	clock *stepClock
}

func newRig(t *testing.T, segs map[string]dynamosegment.SegmentOptions, opts map[string]resolver.SegmentOptions) *rig {
	t.Helper()

	fake := newFake()
	prov, err := dynamosegment.New(fake, &dynamosegment.Options{Table: testTable, Segments: segs})
	require.NoError(t, err)

	clk := &stepClock{now: clocktest.Instant()}
	res, err := resolver.New(prov, &resolver.Options{Segments: opts, Now: clk.Now})
	require.NoError(t, err)

	return &rig{fake: fake, prov: prov, res: res, clock: clk}
}

func (r *rig) ask(t *testing.T, name string, ids ...string) []segment.State {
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

			segs := map[string]dynamosegment.SegmentOptions{"vip": {Layout: layout}}
			rg := newRig(t, segs, map[string]resolver.SegmentOptions{"vip": {Identity: "v"}})

			if layout == dynamosegment.LayoutSet {
				rg.fake.set("vip", "alice")
			} else {
				rg.fake.member("vip", "alice")
			}

			steps := []struct {
				advance   time.Duration
				name      string
				ids       []string
				want      []segment.State
				wantCalls int
			}{
				{name: "first evaluation: one call for both ids", ids: []string{"alice", "bob"},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 1},
				{name: "hits make no call, the negative answer too", ids: []string{"alice", "bob"},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 1},
				{name: "the negative answer expires first", advance: negativeTTL, ids: []string{"alice", "bob"},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 2},
				{name: "then the positive one", advance: cacheTTL, ids: []string{"alice", "bob"},
					want: []segment.State{segment.Member, segment.NotMember}, wantCalls: 3},
			}

			for _, step := range steps {
				rg.clock.advance(step.advance)

				assert.Equal(t, step.want, rg.ask(t, "vip", step.ids...), step.name)
				assert.Equal(t, step.wantCalls, rg.fake.calls(), step.name+": requests")
			}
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
					fake.set(name, "alice")
				} else {
					fake.member(name, "alice")
				}

				segs[name] = dynamosegment.SegmentOptions{Layout: layout}
				opts[name] = resolver.SegmentOptions{Identity: name}
				lookups = append(lookups, segment.Lookup{Segment: name, ID: "alice"})
			}

			prov, err := dynamosegment.New(fake, &dynamosegment.Options{Table: testTable, Segments: segs})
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
				"vip":   {Layout: layout, MetaVersion: true},
				"other": {Layout: layout, MetaVersion: true},
				"keyed": {Layout: layout, VersionKey: "ver#keyed"},
			}
			opts := map[string]resolver.SegmentOptions{
				"vip": {Versioned: true}, "other": {Versioned: true}, "keyed": {Versioned: true},
			}
			rg := newRig(t, segs, opts)
			write := func(name string, ids ...string) {
				if layout == dynamosegment.LayoutSet {
					rg.fake.remove(dynamoproto.MetaPK(name), dynamoproto.SKSet)
					rg.fake.set(name, ids...)

					return
				}

				for _, id := range ids {
					rg.fake.member(name, id)
				}
			}
			refresh := func() error {
				meta := rg.prov.RefreshMeta(t.Context())
				require.NoError(t, meta)

				return rg.res.RefreshVersions(t.Context(), rg.prov)
			}

			write("other", "alice")
			write("keyed", "alice")
			rg.fake.put("ver#keyed", dynamoproto.SKMeta, attrs{dynamoproto.AttrVersion: num(1)})

			// no metadata item: nothing follows, nothing fails
			require.NoError(t, refresh())
			assert.Equal(t, []segment.State{segment.NotMember}, rg.ask(t, "vip", "bob"))
			assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "other", "alice"))
			assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "keyed", "alice"))

			base := rg.fake.calls()

			write("vip", "bob")
			rg.fake.setMetaVersion("vip", 1)
			rg.fake.setMetaVersion("other", 1)
			rg.fake.setMetaVersion("keyed", 9) // ignored: the definition declares its key

			require.NoError(t, refresh())
			assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "vip", "bob"), "the writer's change is seen")
			assert.Equal(
				t, base+3, rg.fake.calls(),
				"the metadata read, the version item of the keyed one, one call for the dropped segment",
			)

			before := rg.fake.calls()

			assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "keyed", "alice"))
			assert.Equal(t, before, rg.fake.calls(), "a declared key wins: no drop for a metadata change")

			// a burst of writes that one read sees is one drop
			for version := 2; version < 10; version++ {
				rg.fake.setMetaVersion("vip", version)
			}

			require.NoError(t, refresh())

			before = rg.fake.calls()
			assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "vip", "bob"))
			assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "vip", "bob"))
			assert.Equal(t, before+1, rg.fake.calls(), "one call for the first ask, the second is a hit")

			// a failed read drops nothing
			rg.fake.setMetaVersion("vip", 20)
			rg.fake.Fail()
			require.Error(t, rg.prov.RefreshMeta(t.Context()))
			require.Error(t, rg.res.RefreshVersions(t.Context(), rg.prov))
			rg.fake.Heal()

			before = rg.fake.calls()
			assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "vip", "bob"))
			assert.Equal(t, before, rg.fake.calls(), "the answer came from the cache")
		})
	}
}

// A segment of the set layout that is held whole is dropped by a new token and read again at the next step.
func TestResolver_OverTheProvider_HeldSet(t *testing.T) {
	t.Parallel()

	segs := map[string]dynamosegment.SegmentOptions{"vip": {Layout: dynamosegment.LayoutSet, MetaVersion: true}}
	rg := newRig(t, segs, map[string]resolver.SegmentOptions{"vip": {Versioned: true, Hold: true}})
	rg.fake.set("vip", "alice")
	rg.fake.setMetaVersion("vip", 1)

	require.NoError(t, rg.prov.RefreshMeta(t.Context()))
	require.NoError(t, rg.res.RefreshVersions(t.Context(), rg.prov))
	require.NoError(t, rg.res.RefreshHeld(t.Context(), rg.clock.Now(), rg.prov, rg.prov))

	assert.True(t, rg.res.Status().Segments["vip"].Held, "held whole")

	before := rg.fake.calls()

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, rg.ask(t, "vip", "alice", "bob"))
	assert.Equal(t, before, rg.fake.calls(), "answered locally, no BatchGetItem")

	rg.fake.set("vip", "alice", "bob")
	rg.fake.setMetaVersion("vip", 2)

	require.NoError(t, rg.prov.RefreshMeta(t.Context()))
	require.NoError(t, rg.res.RefreshVersions(t.Context(), rg.prov))
	assert.False(t, rg.res.Status().Segments["vip"].Held, "dropped by the new token")

	require.NoError(t, rg.res.RefreshHeld(t.Context(), rg.clock.Now(), rg.prov, rg.prov))
	assert.True(t, rg.res.Status().Segments["vip"].Held, "read again")
	assert.Equal(t, []segment.State{segment.Member, segment.Member}, rg.ask(t, "vip", "alice", "bob"))
}

// A keys segment is never held: its size says that it is too large, and the members are not listed.
func TestResolver_OverTheProvider_KeysIsNeverHeld(t *testing.T) {
	t.Parallel()

	segs := map[string]dynamosegment.SegmentOptions{"vip": {Layout: dynamosegment.LayoutKeys}}
	rg := newRig(t, segs, map[string]resolver.SegmentOptions{"vip": {Hold: true}})
	rg.fake.member("vip", "alice")

	require.NoError(t, rg.res.RefreshHeld(t.Context(), rg.clock.Now(), rg.prov, rg.prov))
	assert.False(t, rg.res.Status().Segments["vip"].Held)
	assert.Equal(t, []segment.State{segment.Member}, rg.ask(t, "vip", "alice"))
	assert.Equal(t, 1, rg.fake.calls())
}
