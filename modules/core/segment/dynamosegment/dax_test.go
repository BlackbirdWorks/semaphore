package dynamosegment_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

const (
	daxInterval = 10 * time.Second
	daxTTL      = 5 * time.Minute
	segHand     = "hand"
)

// daxRig is a provider with a plain client and a DAX client over the same table, and one injected clock.
type daxRig struct {
	plain    *fakeClient
	dax      *fakeDAX
	clock    *windowClock
	prov     *dynamosegment.Provider
	counters *dynamosegment.Counters
}

func newDAXRig(t *testing.T) *daxRig {
	t.Helper()

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()
	cluster := newFakeDAX(plain, clk, daxTTL)
	counters := &dynamosegment.Counters{}

	prov, err := dynamosegment.New(plain, &dynamosegment.Options{
		Table: testTable, Observer: counters, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
		Accelerated: cluster, AcceleratedItemTTL: daxTTL, MetaInterval: daxInterval,
		Segments: map[string]dynamosegment.SegmentOptions{
			segVIP:   {MetaVersion: true},
			segOther: {MetaVersion: true},
			segHand:  {},
			"pinned": {VersionKey: "pinned-ver"},
			"snap":   {Layout: dynamosegment.LayoutSet, MetaVersion: true},
		},
	})
	require.NoError(t, err)

	return &daxRig{plain: plain, dax: cluster, clock: clk, prov: prov, counters: counters}
}

func (r *daxRig) read(t *testing.T, names ...string) []segment.State {
	t.Helper()

	lookups := make([]segment.Lookup, len(names))
	for i, name := range names {
		lookups[i] = segment.Lookup{Segment: name, ID: memAlice}
	}

	require.NoError(t, r.prov.Contains(t.Context(), lookups))

	return states(lookups)
}

// settle reads the metadata once and lets every window that this opened end: the state of a relay that runs.
func (r *daxRig) settle(t *testing.T) {
	t.Helper()

	require.NoError(t, r.prov.RefreshMeta(t.Context()))
	r.clock.advance(daxTTL)
}

func TestProvider_AcceleratedRouting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		arrange         func(t *testing.T, rig *daxRig)
		names           []string
		wantStates      []segment.State
		wantDAX         []daxRequest
		wantPlain       []bool
		wantBypassed    uint64
		wantAccelTrips  uint64
		wantTotalTrips  uint64
		wantWindowTrips uint64
	}{
		{
			name:       "a segment that follows nothing goes through DAX, eventually consistent",
			names:      []string{segHand},
			wantStates: []segment.State{segment.Member},
			wantDAX:    []daxRequest{{keys: 1, consistent: false}}, wantAccelTrips: 1, wantTotalTrips: 1,
		},
		{
			name: "a followed segment after its window goes through DAX",
			arrange: func(t *testing.T, rig *daxRig) {
				t.Helper()
				rig.settle(t)
			},
			names:      []string{segVIP},
			wantStates: []segment.State{segment.Member},
			wantDAX:    []daxRequest{{keys: 1, consistent: false}}, wantAccelTrips: 1, wantTotalTrips: 1,
		},
		{
			name:         "a followed segment whose version was not read yet reads the table, consistently",
			names:        []string{segVIP},
			wantStates:   []segment.State{segment.Member},
			wantPlain:    []bool{true},
			wantBypassed: 1, wantTotalTrips: 1, wantWindowTrips: 1,
		},
		{
			name: "a followed segment inside its window reads the table, consistently",
			arrange: func(t *testing.T, rig *daxRig) {
				t.Helper()
				rig.settle(t)
				rig.plain.setMetaVersion(segVIP, 2)
				require.NoError(t, rig.prov.RefreshMeta(t.Context()))
				rig.clock.advance(daxTTL - time.Second)
			},
			names:      []string{segVIP},
			wantStates: []segment.State{segment.Member},
			wantPlain:  []bool{true}, wantBypassed: 1, wantTotalTrips: 1, wantWindowTrips: 1,
		},
		{
			name: "a segment with an explicit version item follows it",
			arrange: func(t *testing.T, rig *daxRig) {
				t.Helper()
				_, err := rig.prov.Version(t.Context(), "pinned")
				require.NoError(t, err)
			},
			names:      []string{"pinned"},
			wantStates: []segment.State{segment.NotMember},
			wantPlain:  []bool{true}, wantBypassed: 1, wantTotalTrips: 1, wantWindowTrips: 1,
		},
		{
			name: "one call with a segment in its window and one out of it: one request to each client",
			arrange: func(t *testing.T, rig *daxRig) {
				t.Helper()
				rig.settle(t)
				rig.plain.setMetaVersion(segVIP, 2)
				require.NoError(t, rig.prov.RefreshMeta(t.Context()))
			},
			names:      []string{segVIP, segOther, segHand},
			wantStates: []segment.State{segment.Member, segment.Member, segment.Member},
			wantDAX:    []daxRequest{{keys: 2, consistent: false}},
			wantPlain:  []bool{true}, wantBypassed: 1, wantAccelTrips: 1, wantTotalTrips: 2, wantWindowTrips: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			for _, name := range []string{segVIP, segOther, segHand} {
				rig.plain.member(name, memAlice)
			}

			rig.plain.setMetaVersion(segVIP, 1)
			rig.plain.setMetaVersion(segOther, 1)

			if tt.arrange != nil {
				tt.arrange(t, rig)
			}

			metaReads := len(rig.plain.batches) // the plain requests that arrange sent: the lookups come after

			assert.Equal(t, tt.wantStates, rig.read(t, tt.names...))
			assert.Equal(t, tt.wantDAX, rig.dax.asked())

			rig.plain.mu.Lock()
			plainAfter := append([]bool(nil), rig.plain.consistents[metaReads:]...)
			rig.plain.mu.Unlock()

			assert.Equal(t, tt.wantPlain, plainAfter)

			stats := rig.counters.Snapshot()
			assert.Equal(t, tt.wantBypassed, stats.AcceleratorBypassed)
			assert.Equal(t, tt.wantAccelTrips, stats.AcceleratedRoundTrips)
			assert.Equal(t, tt.wantTotalTrips, stats.RoundTrips)
			assert.Equal(t, tt.wantWindowTrips, stats.ConsistentWindow)
		})
	}
}

// The two requests of a call that mixes segments are in flight at the same time: each waits for the other.
func TestProvider_AcceleratedMixedCallIsConcurrent(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.member(segVIP, memAlice)
	rig.plain.member(segHand, memAlice)
	rig.plain.setMetaVersion(segVIP, 1)

	var meet sync.WaitGroup

	meet.Add(2)

	rendezvous := func(ctx context.Context) {
		meet.Done()

		done := make(chan struct{})

		go func() { meet.Wait(); close(done) }()

		select {
		case <-done:
		case <-ctx.Done():
		}
	}

	rig.dax.onCall = func() { rendezvous(t.Context()) }
	rig.plain.hook = func() { rendezvous(t.Context()) }

	// segVIP: version not read yet, so the table; segHand: DAX
	assert.Equal(t, []segment.State{segment.Member, segment.Member}, rig.read(t, segVIP, segHand))
	assert.Len(t, rig.dax.asked(), 1)
	assert.Len(t, rig.plain.batches, 1)
}

// The stale cache case end to end: DAX caches a member as absent, the writer adds it and raises the version, and the
// relay answers member within one metadata interval and keeps answering member after the window, when the entry of
// DAX has expired.
func TestProvider_AcceleratedStaleCache(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.setMetaVersion(segVIP, 1)
	rig.settle(t) // the window of the first token has ended

	assert.Equal(t, []segment.State{segment.NotMember}, rig.read(t, segVIP), "alice is no member: DAX caches the absence")
	require.Len(t, rig.dax.asked(), 1)

	rig.clock.advance(time.Minute)

	rig.plain.member(segVIP, memAlice) // the writer: the member item first, then the version
	rig.plain.setMetaVersion(segVIP, 2)

	assert.Equal(t, []segment.State{segment.NotMember}, rig.read(t, segVIP),
		"before the poll sees the version, DAX still answers with its cached absence")

	rig.clock.advance(daxInterval)
	require.NoError(t, rig.prov.RefreshMeta(t.Context()))

	assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segVIP), "the version was seen: the table answers")

	rig.clock.advance(daxTTL / 2)
	assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segVIP), "still inside the window of one item TTL")

	rig.clock.advance(daxTTL / 2)
	assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segVIP),
		"after the window DAX answers again, and its entry has expired")
	assert.Equal(t, []daxRequest{{keys: 1}, {keys: 1}, {keys: 1}}, rig.dax.asked(),
		"DAX was asked before the change, before the poll, and after the window; never inside it")
}

func TestProvider_AcceleratedWindowLength(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		ttl          time.Duration
		interval     time.Duration
		after        time.Duration
		wantAccelRun int
	}{
		{name: "the item TTL is longer than the interval: one TTL", ttl: daxTTL, interval: daxInterval,
			after: daxTTL - time.Second, wantAccelRun: 0},
		{name: "one TTL later DAX serves again", ttl: daxTTL, interval: daxInterval, after: daxTTL, wantAccelRun: 1},
		{name: "an interval longer than the TTL: one interval", ttl: time.Second, interval: daxInterval,
			after: daxInterval - time.Second, wantAccelRun: 0},
		{name: "the zero TTL is the DAX default", ttl: 0, interval: daxInterval, after: daxTTL, wantAccelRun: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
			plain := newFake()
			plain.member(segVIP, memAlice)
			plain.setMetaVersion(segVIP, 1)

			cluster := newFakeDAX(plain, clk, tt.ttl)
			prov, err := dynamosegment.New(plain, &dynamosegment.Options{
				Table: testTable, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
				Accelerated: cluster, AcceleratedItemTTL: tt.ttl, MetaInterval: tt.interval,
				Segments: map[string]dynamosegment.SegmentOptions{segVIP: {MetaVersion: true}},
			})
			require.NoError(t, err)

			require.NoError(t, prov.RefreshMeta(t.Context()))
			clk.advance(tt.after)

			lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
			require.NoError(t, prov.Contains(t.Context(), lookups))
			assert.Equal(t, segment.Member, lookups[0].State)
			assert.Len(t, cluster.asked(), tt.wantAccelRun)
		})
	}
}

// Everything that is not a member lookup reads the table: the metadata, the version, the size and the snapshot.
func TestProvider_AcceleratedReadsOfTheTableOnly(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.set("snap", memAlice, "bob")
	rig.plain.setMetaVersion("snap", 3)
	ctx := t.Context()

	require.NoError(t, rig.prov.Init(ctx))
	require.NoError(t, rig.prov.RefreshMeta(ctx))

	version, err := rig.prov.Version(ctx, "snap")
	require.NoError(t, err)
	assert.NotEmpty(t, version)

	size, err := rig.prov.Size(ctx, "snap")
	require.NoError(t, err)
	assert.Equal(t, 2, size)

	var members []string

	for id, memberErr := range rig.prov.Members(ctx, "snap") {
		require.NoError(t, memberErr)

		members = append(members, id)
	}

	assert.ElementsMatch(t, []string{memAlice, "bob"}, members)
	assert.Empty(t, rig.dax.asked(), "DAX saw none of them")
}

func TestProvider_AcceleratedFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure   error
		name      string
		wantClass dynamosegment.Class
	}{
		{name: "the cluster cannot be reached", failure: errBoom, wantClass: dynamosegment.ClassUnavailable},
		{
			name: "the cluster throttles", wantClass: dynamosegment.ClassUnavailable,
			failure: &smithy.GenericAPIError{Code: "ThrottlingException"},
		},
		{
			name: "the cluster refuses the request", wantClass: dynamosegment.ClassServer,
			failure: &smithy.GenericAPIError{Code: "AccessDeniedException"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			rig.plain.member(segHand, memAlice)
			rig.dax.fail(tt.failure)

			lookups := []segment.Lookup{{Segment: segHand, ID: memAlice}}
			err := rig.prov.Contains(t.Context(), lookups)

			var lookupErr *dynamosegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(t, segment.Unknown, lookups[0].State)
			assert.Empty(t, rig.plain.batches, "no fallback to the table")

			status := rig.prov.Status()
			assert.True(t, status.Accelerated)
			assert.Equal(t, tt.wantClass, status.AcceleratorFailure)
			assert.False(t, status.AcceleratorReady)
			assert.Equal(t, dynamosegment.ClassNone, status.LastFailure, "the table was not asked: it is not at fault")
		})
	}
}

func TestProvider_AcceleratedStatusRecovers(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.member(segHand, memAlice)
	rig.dax.fail(errBoom)
	assert.Error(t, rig.prov.Contains(t.Context(), []segment.Lookup{{Segment: segHand, ID: memAlice}}))

	rig.dax.fail(nil)
	assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segHand))

	status := rig.prov.Status()
	assert.Equal(t, dynamosegment.ClassNone, status.AcceleratorFailure)
	assert.True(t, status.AcceleratorReady)
}

func TestNew_AcceleratedOptions(t *testing.T) {
	t.Parallel()

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()

	tests := []struct {
		name    string
		opts    dynamosegment.Options
		wantErr bool
	}{
		{name: "DAX with eventually consistent reads", opts: dynamosegment.Options{Table: testTable}, wantErr: false},
		{
			name: "DAX with consistent reads", wantErr: true,
			opts: dynamosegment.Options{Table: testTable, ConsistentRead: true},
		},
		{
			name: "a negative item TTL", wantErr: true,
			opts: dynamosegment.Options{Table: testTable, AcceleratedItemTTL: -time.Second},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.opts.Accelerated = newFakeDAX(plain, clk, daxTTL)
			_, err := dynamosegment.New(plain, &tt.opts)

			if tt.wantErr {
				require.ErrorIs(t, err, dynamosegment.ErrInvalidOptions)

				return
			}

			require.NoError(t, err)
		})
	}
}
