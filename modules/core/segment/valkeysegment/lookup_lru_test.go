package valkeysegment_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	idZed      = "zed"
	lruMember  = 30 * time.Second // the TTL of a member, the default
	lruNegTTL  = 5 * time.Second  // the TTL of a non-member, the default
	opAdd      = "add"
	opRemove   = "remove"
	opDrop     = "drop"
	opFail     = "fail"
	opHeal     = "heal"
	opVersion  = "version"
	firstOfTwo = "1"
	second     = "2"
)

// lruClock is the clock of the resolver of a test: it only moves when the test advances it.
type lruClock struct {
	now time.Time
	mu  sync.Mutex
}

// layoutCase is one way of storing the members of a lookup segment. Every row of the LRU tables runs for each.
type layoutCase struct {
	name   string
	layout valkeysegment.Layout
}

// lruRig is a resolver over a provider over the stub server, with two segments of one layout.
type lruRig struct {
	srv      *stubServer
	res      *resolver.Resolver
	clk      *lruClock
	counters *valkeysegment.Counters
	lc       layoutCase
}

// lruStep is one action and one lookup of a row.
type lruStep struct {
	op          string // opAdd, opRemove, opDrop, opFail, opHeal, opVersion or empty
	seg         string // the suffix of the segment of the action and the lookup
	id          string // the member of the action
	token       string // the version of opVersion
	lookup      string // the member to look up; empty means no lookup
	advance     time.Duration
	wantTrips   uint64 // the round trips of the lookup; skipped when skipTrips
	want        segment.State
	skipTrips   bool
	wantFailure bool
}

func (c *lruClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *lruClock) Advance(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(by)
}

// key is the key (set) or the prefix of the member keys (keys) of a segment of the rig.
func (lc layoutCase) key(seg string) string {
	if lc.layout == valkeysegment.LayoutKeys {
		return "k:" + seg + ":"
	}

	return "s:{" + seg + "}"
}

func layoutCases() []layoutCase {
	return []layoutCase{
		{name: "set", layout: valkeysegment.LayoutSet},
		{name: "keys", layout: valkeysegment.LayoutKeys},
	}
}

func (r *lruRig) seg(suffix string) string { return r.lc.name + suffix }

// seed writes the members of a segment, in the way of the layout.
func (r *lruRig) seed(suffix string, ids ...string) {
	key := r.lc.key(r.seg(suffix))

	if r.lc.layout == valkeysegment.LayoutKeys {
		for _, id := range ids {
			r.srv.setKey(key + id)
		}

		return
	}

	r.srv.setMembers(key, ids...)
}

func (r *lruRig) add(suffix, id string) {
	key := r.lc.key(r.seg(suffix))

	if r.lc.layout == valkeysegment.LayoutKeys {
		r.srv.setKey(key + id)

		return
	}

	r.srv.addMember(key, id)
}

func (r *lruRig) remove(suffix, id string) {
	key := r.lc.key(r.seg(suffix))

	if r.lc.layout == valkeysegment.LayoutKeys {
		r.srv.removeKey(key + id)

		return
	}

	r.srv.removeMember(key, id)
}

// drop makes the segment missing from the store: no set, and no member key.
func (r *lruRig) drop(suffix string, ids ...string) {
	key := r.lc.key(r.seg(suffix))

	if r.lc.layout == valkeysegment.LayoutKeys {
		for _, id := range ids {
			r.srv.removeKey(key + id)
		}

		return
	}

	r.srv.removeSet(key)
}

func newLRURig(t *testing.T, lcase layoutCase, missing valkeysegment.MissingKey) *lruRig {
	t.Helper()

	rig := &lruRig{
		srv:      newStubServer(t),
		clk:      &lruClock{now: clocktest.Instant()},
		counters: &valkeysegment.Counters{},
		lc:       lcase,
	}

	opts := &valkeysegment.Options{
		MissingKey: missing,
		Timeout:    callTimeout,
		Observer:   rig.counters,
		Segments: map[string]valkeysegment.SegmentOptions{
			rig.seg(firstOfTwo): {Layout: lcase.layout, Key: lcase.key(rig.seg(firstOfTwo))},
			rig.seg(second):     {Layout: lcase.layout, Key: lcase.key(rig.seg(second))},
		},
		Atomic: nil,
		Logger: nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		KeyPrefix:        "",
		Pipelining:       "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	}

	prov := newProvider(t, rig.srv, opts)

	res, err := resolver.New(prov, &resolver.Options{Now: rig.clk.Now})
	require.NoError(t, err)

	rig.res = res

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		require.NoError(t, res.Shutdown(ctx)) // the provider is shut down by newProvider
	})

	return rig
}

func (r *lruRig) act(step *lruStep) {
	r.clk.Advance(step.advance)

	switch step.op {
	case opAdd:
		r.add(step.seg, step.id)
	case opRemove:
		r.remove(step.seg, step.id)
	case opDrop:
		r.drop(step.seg, idAlice, idCarol)
	case opFail:
		r.srv.Fail()
	case opHeal:
		r.srv.Heal()
	case opVersion:
		r.res.SetVersion(r.seg(step.seg), step.token)
	}
}

// run does the steps of a row: the action, then the lookup, and checks the answer and the round trips of each.
func (r *lruRig) run(t *testing.T, steps []lruStep) {
	t.Helper()

	for i := range steps {
		step := &steps[i]
		r.act(step)

		if step.lookup == "" {
			continue
		}

		before := r.counters.Snapshot().RoundTrips
		lookups := []segment.Lookup{{Segment: r.seg(step.seg), ID: step.lookup}}
		err := r.res.Contains(context.Background(), lookups)

		if step.wantFailure {
			require.Error(t, err, "step %d", i)
		} else {
			require.NoError(t, err, "step %d", i)
		}

		assert.Equal(t, step.want, lookups[0].State, "step %d", i)

		if !step.skipTrips {
			assert.Equal(t, step.wantTrips, r.counters.Snapshot().RoundTrips-before, "round trips of step %d", i)
		}
	}
}

// The cache of a lookup segment answers the same for both layouts: a hit, a miss, a non-member, the TTL of both
// without a version key, a version change, the policy for a missing segment and the failure of the store. Each row
// runs for the layout set and for the layout keys.
func TestLookupLRUIsTheSameForBothLayouts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		missing valkeysegment.MissingKey
		steps   []lruStep
	}{
		{
			name: "a member is cached",
			steps: []lruStep{
				{lookup: idAlice, seg: firstOfTwo, want: segment.Member, wantTrips: 1},
				{lookup: idAlice, seg: firstOfTwo, want: segment.Member, wantTrips: 0},
			},
		},
		{
			name: "a non-member is cached",
			steps: []lruStep{
				{lookup: idZed, seg: firstOfTwo, want: segment.NotMember, wantTrips: 1},
				{lookup: idZed, seg: firstOfTwo, want: segment.NotMember, wantTrips: 0},
			},
		},
		{
			name: "a member lives for the ttl, with no version key",
			steps: []lruStep{
				{lookup: idAlice, seg: firstOfTwo, want: segment.Member, wantTrips: 1},
				{op: opRemove, seg: firstOfTwo, id: idAlice},
				{advance: lruMember - time.Second, lookup: idAlice, seg: firstOfTwo, want: segment.Member},
				{advance: 2 * time.Second, lookup: idAlice, seg: firstOfTwo, want: segment.NotMember, wantTrips: 1},
				{lookup: idAlice, seg: firstOfTwo, want: segment.NotMember, wantTrips: 0},
			},
		},
		{
			name: "a non-member lives for the negative ttl, with no version key",
			steps: []lruStep{
				{lookup: idZed, seg: firstOfTwo, want: segment.NotMember, wantTrips: 1},
				{op: opAdd, seg: firstOfTwo, id: idZed},
				{advance: lruNegTTL - time.Second, lookup: idZed, seg: firstOfTwo, want: segment.NotMember},
				{advance: 2 * time.Second, lookup: idZed, seg: firstOfTwo, want: segment.Member, wantTrips: 1},
			},
		},
		{
			name: "a new version makes the cached answers misses",
			steps: []lruStep{
				{lookup: idAlice, seg: firstOfTwo, want: segment.Member, wantTrips: 1},
				{op: opRemove, seg: firstOfTwo, id: idAlice},
				{lookup: idAlice, seg: firstOfTwo, want: segment.Member},
				{op: opVersion, seg: firstOfTwo, token: "v2", lookup: idAlice, want: segment.NotMember, wantTrips: 1},
				{op: opVersion, seg: firstOfTwo, token: "v2", lookup: idAlice, want: segment.NotMember},
			},
		},
		{
			name: "two segments on one connection never share an answer",
			steps: []lruStep{
				{lookup: idAlice, seg: firstOfTwo, want: segment.Member, wantTrips: 1},
				{lookup: idAlice, seg: second, want: segment.NotMember, wantTrips: 1},
				{lookup: idAlice, seg: firstOfTwo, want: segment.Member},
				{lookup: idAlice, seg: second, want: segment.NotMember},
			},
		},
		{
			name: "a failing store is unknown and never cached",
			steps: []lruStep{
				{
					op:          opFail,
					lookup:      idAlice,
					seg:         firstOfTwo,
					want:        segment.Unknown,
					wantFailure: true,
					skipTrips:   true,
				},
				{op: opHeal, lookup: idAlice, seg: firstOfTwo, want: segment.Member, wantTrips: 1},
				{op: opFail, lookup: idAlice, seg: firstOfTwo, want: segment.Member},
			},
		},
	}

	for _, tt := range tests {
		for _, lcase := range layoutCases() {
			t.Run(tt.name+"/"+lcase.name, func(t *testing.T) {
				t.Parallel()

				rig := newLRURig(t, lcase, tt.missing)
				rig.seed(firstOfTwo, idAlice, idCarol)
				rig.seed(second, idCarol)

				rig.run(t, tt.steps)
			})
		}
	}
}

// What a segment that is not in the store means is the policy missingKey for a set. A segment of the layout keys has
// no key to miss: a member key that is not there is a non-member, with either setting. Both answers are cached by
// their kind: a non-member for the negative ttl, an unknown never.
func TestLookupLRUOfAMissingSegment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		missing      valkeysegment.MissingKey
		wantSet      segment.State
		wantKeys     segment.State
		wantSetAfter segment.State // after the segment is loaded and the negative ttl has passed
	}{
		{
			name: "missing key is a non-member", missing: valkeysegment.MissingNotMember,
			wantSet: segment.NotMember, wantKeys: segment.NotMember, wantSetAfter: segment.Member,
		},
		{
			name: "missing key is unknown", missing: valkeysegment.MissingUnknown,
			wantSet: segment.Unknown, wantKeys: segment.NotMember, wantSetAfter: segment.Member,
		},
	}

	for _, tt := range tests {
		for _, lcase := range layoutCases() {
			t.Run(tt.name+"/"+lcase.name, func(t *testing.T) {
				t.Parallel()

				rig := newLRURig(t, lcase, tt.missing)
				want := tt.wantSet

				if lcase.layout == valkeysegment.LayoutKeys {
					want = tt.wantKeys
				}

				lookups := []segment.Lookup{{Segment: rig.seg(firstOfTwo), ID: idAlice}}
				require.NoError(t, rig.res.Contains(context.Background(), lookups))
				assert.Equal(t, want, lookups[0].State)

				// the segment is loaded, and the ttl of a non-member has passed: a cached non-member and a segment
				// that was found missing are asked again
				rig.seed(firstOfTwo, idAlice)
				rig.clk.Advance(lruNegTTL + time.Second)

				lookups = []segment.Lookup{{Segment: rig.seg(firstOfTwo), ID: idAlice}}
				require.NoError(t, rig.res.Contains(context.Background(), lookups))
				assert.Equal(t, segment.Member, lookups[0].State)
			})
		}
	}
}

// The policy onError of a segment turns the unknown answer of a failing store into the same outcome for both layouts.
func TestLookupFailureOutcomeIsTheSameForBothLayouts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		onError segment.OnError
		want    segment.State
	}{
		{name: "not a member", onError: segment.OnErrorNotMember, want: segment.NotMember},
		{name: "a member", onError: segment.OnErrorMember, want: segment.Member},
		{name: "unknown", onError: segment.OnErrorUnknown, want: segment.Unknown},
		{name: "the default", onError: "", want: segment.NotMember},
	}

	for _, tt := range tests {
		for _, lcase := range layoutCases() {
			t.Run(tt.name+"/"+lcase.name, func(t *testing.T) {
				t.Parallel()

				rig := newLRURig(t, lcase, valkeysegment.MissingNotMember)
				rig.seed(firstOfTwo, idAlice)
				rig.srv.Fail()

				lookups := []segment.Lookup{{Segment: rig.seg(firstOfTwo), ID: idAlice}}
				require.Error(t, rig.res.Contains(context.Background(), lookups))
				assert.Equal(t, segment.Unknown, lookups[0].State)

				def := segment.Definition{Name: rig.seg(firstOfTwo), OnError: tt.onError}
				assert.Equal(t, tt.want, def.Resolve(lookups[0].State))
			})
		}
	}
}

// One call of the resolver with the lookups of many segments of both layouts is one round trip to the store: one
// flush, one MULTI and one EXEC. The lookups that the cache answers are not sent; a call that the cache answers whole
// sends nothing.
func TestLookupsOfOneEvaluationAreOneRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		missing     valkeysegment.MissingKey
		segments    int
		warmFirst   int // lookups answered by the cache before the call
		wantTrips   uint64
		wantFlushes int64
	}{
		{name: "one segment, cold", segments: 1, wantTrips: 1, wantFlushes: 1},
		{name: "three segments, cold", segments: 3, wantTrips: 1, wantFlushes: 1},
		{name: "ten segments, cold", segments: 10, wantTrips: 1, wantFlushes: 1},
		{name: "ten segments, one cached", segments: 10, warmFirst: 1, wantTrips: 1, wantFlushes: 1},
		{name: "ten segments, nine cached", segments: 10, warmFirst: 9, wantTrips: 1, wantFlushes: 1},
		{name: "ten segments, all cached", segments: 10, warmFirst: 10},
		{name: "three segments, cold, missing key unknown", missing: valkeysegment.MissingUnknown, segments: 3,
			wantTrips: 1, wantFlushes: 1},
		{name: "ten segments, one cached, missing key unknown", missing: valkeysegment.MissingUnknown, segments: 10,
			warmFirst: 1, wantTrips: 1, wantFlushes: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			segs := make(map[string]valkeysegment.SegmentOptions, tt.segments)
			lookups := make([]segment.Lookup, tt.segments)

			for i := range tt.segments {
				name := "seg" + strconv.Itoa(i)
				lookups[i] = lk(name, idAlice)

				if i%2 == 0 { // mixed layouts: the even segments are sets, the odd ones are member keys
					segs[name] = valkeysegment.SegmentOptions{Key: "s:{" + name + "}"}
					srv.setMembers("s:{"+name+"}", idAlice)
				} else {
					segs[name] = valkeysegment.SegmentOptions{Layout: valkeysegment.LayoutKeys, Key: "k:" + name + ":"}
					srv.setKey("k:" + name + ":" + idAlice)
				}
			}

			counters := &valkeysegment.Counters{}
			prov := newProvider(t, srv, &valkeysegment.Options{
				MissingKey: tt.missing, Timeout: callTimeout, Observer: counters, Segments: segs,
				Atomic: nil,
				Logger: nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})

			require.NoError(t, prov.Init(context.Background())) // the first use of a connection writes its own setup

			clk := &lruClock{now: clocktest.Instant()}
			res, err := resolver.New(prov, &resolver.Options{Now: clk.Now})
			require.NoError(t, err)

			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
				defer cancel()

				require.NoError(t, res.Shutdown(ctx))
			})

			if tt.warmFirst > 0 {
				warm := make([]segment.Lookup, tt.warmFirst)
				copy(warm, lookups)
				require.NoError(t, res.Contains(context.Background(), warm))
			}

			trips, writes := counters.Snapshot().RoundTrips, srv.writes.Load()
			multis, execs := srv.count("multi"), srv.count("exec")

			require.NoError(t, res.Contains(context.Background(), lookups))

			for i := range lookups {
				assert.Equal(t, segment.Member, lookups[i].State, "lookup %d", i)
			}

			assert.Equal(t, tt.wantTrips, counters.Snapshot().RoundTrips-trips, "round trips")
			assert.Equal(t, tt.wantFlushes, srv.writes.Load()-writes, "flushes")
			assert.Equal(t, int(tt.wantTrips), srv.count("multi")-multis, "MULTI")
			assert.Equal(t, int(tt.wantTrips), srv.count("exec")-execs, "EXEC")
		})
	}
}

// With the transaction off the call is still one flush, and with it on a cluster client sends one transaction for each
// slot: see TestNewSendsOneTransactionForEachSlot.
func TestLookupsWithoutTransactionAreOneRoundTrip(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	counters := &valkeysegment.Counters{}
	opts := atomicOptions(counters)
	opts.Atomic = new(false)
	prov := newProvider(t, srv, opts)

	require.NoError(t, prov.Init(context.Background()))

	writes := srv.writes.Load()
	lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice), lk(segGhost, idAlice)}

	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, uint64(1), counters.Snapshot().RoundTrips)
	assert.Equal(t, int64(1), srv.writes.Load()-writes)
	assert.Equal(t, 0, srv.count("multi"))
}
