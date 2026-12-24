package dynamosegment_test

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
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

// logLines are the records that the logger of a context wrote, one JSON object each.
type logLines struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// leavingDAX is a cluster whose call ends the context of the caller and answers with the code Unknown, as the library
// does for a raw cancel.
type leavingDAX struct {
	*fakeDAX

	cancel context.CancelFunc
}

// daxWindow is how long the lookups of a segment read the table after its version changed.
func daxWindow() time.Duration { return dynamosegment.AcceleratedWindow(daxInterval, daxTTL) }

func newDAXRig(t *testing.T) *daxRig {
	t.Helper()

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()
	plain.stamp = clk.Now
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
	r.clock.advance(daxWindow())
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
		wantTotalTrips  uint64
		wantWindowTrips uint64
	}{
		{
			name:       "a segment that follows nothing goes through DAX, eventually consistent",
			names:      []string{segHand},
			wantStates: []segment.State{segment.Member},
			wantDAX:    []daxRequest{{keys: 1, consistent: false}}, wantTotalTrips: 1,
		},
		{
			name: "a followed segment after its window goes through DAX",
			arrange: func(t *testing.T, rig *daxRig) {
				t.Helper()
				rig.settle(t)
			},
			names:      []string{segVIP},
			wantStates: []segment.State{segment.Member},
			wantDAX:    []daxRequest{{keys: 1, consistent: false}}, wantTotalTrips: 1,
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
			wantPlain:  []bool{true}, wantBypassed: 1, wantTotalTrips: 2, wantWindowTrips: 1,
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
			assert.Equal(t, tt.wantTotalTrips, stats.RoundTrips)
			assert.Equal(t, tt.wantTotalTrips-tt.wantWindowTrips, stats.RoundTrips-stats.ConsistentWindow,
				"the requests to DAX are the others")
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

	rig.dax.onCall = rendezvous
	rig.plain.hook = rendezvous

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

	assert.Equal(t, []segment.State{segment.NotMember}, rig.read(t, segVIP),
		"alice is no member: DAX caches the absence")
	require.Len(t, rig.dax.asked(), 1)

	rig.clock.advance(time.Minute)

	rig.plain.member(segVIP, memAlice) // the writer: the member item first, then the version
	rig.plain.setMetaVersion(segVIP, 2)

	assert.Equal(t, []segment.State{segment.NotMember}, rig.read(t, segVIP),
		"before the poll sees the version, DAX still answers with its cached absence")

	rig.clock.advance(daxInterval)
	require.NoError(t, rig.prov.RefreshMeta(t.Context()))

	assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segVIP), "the version was seen: the table answers")

	rig.clock.advance(daxTTL)
	assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segVIP),
		"one item TTL after the poll the window is still open: it keeps a margin")

	rig.clock.advance(daxWindow() - daxTTL)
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
		before       time.Duration // before the end of the window
		wantWindow   time.Duration
		wantAccelRun int
	}{
		{
			name: "the item TTL is longer than the interval: the TTL, one interval and the allowance",
			ttl:  daxTTL, interval: daxInterval, before: time.Second,
			wantWindow: daxTTL + daxInterval + dynamosegment.AcceleratedLagAllowance, wantAccelRun: 0,
		},
		{
			name: "at the end of the window DAX serves again",
			ttl:  daxTTL, interval: daxInterval, before: 0,
			wantWindow: daxTTL + daxInterval + dynamosegment.AcceleratedLagAllowance, wantAccelRun: 1,
		},
		{
			name: "an interval longer than the TTL: the interval twice and the allowance",
			ttl:  time.Second, interval: daxInterval, before: time.Second,
			wantWindow: 2*daxInterval + dynamosegment.AcceleratedLagAllowance, wantAccelRun: 0,
		},
		{
			name: "the zero TTL is the DAX default",
			ttl:  0, interval: daxInterval, before: 0,
			wantWindow: daxTTL + daxInterval + dynamosegment.AcceleratedLagAllowance, wantAccelRun: 1,
		},
		{
			name: "the default interval and TTL: more than five seconds of margin",
			ttl:  0, interval: 0, before: 0,
			wantWindow:   daxTTL + dynamosegment.DefaultMetaInterval + dynamosegment.AcceleratedLagAllowance,
			wantAccelRun: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantWindow, dynamosegment.AcceleratedWindow(tt.interval, tt.ttl))
			assert.Greater(t, tt.wantWindow-max(tt.interval, tt.ttl), 5*time.Second, "the margin is at least 5 s")

			clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
			plain := newFake()
			plain.member(segVIP, memAlice)
			plain.setMetaVersion(segVIP, 1)

			cluster := newFakeDAX(plain, clk, cmp.Or(tt.ttl, daxTTL))
			prov, err := dynamosegment.New(plain, &dynamosegment.Options{
				Table: testTable, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
				Accelerated: cluster, AcceleratedItemTTL: tt.ttl, MetaInterval: tt.interval,
				Segments: map[string]dynamosegment.SegmentOptions{segVIP: {MetaVersion: true}},
			})
			require.NoError(t, err)

			require.NoError(t, prov.RefreshMeta(t.Context()))
			clk.advance(tt.wantWindow - tt.before)

			lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
			require.NoError(t, prov.Contains(t.Context(), lookups))
			assert.Equal(t, segment.Member, lookups[0].State)
			assert.Len(t, cluster.asked(), tt.wantAccelRun)
		})
	}
}

// The replica lag of a cache fill: another relay asks DAX for the key just after the writer put the member, the
// eventually consistent read of the miss is behind, and DAX caches the absence for a full item TTL, counted from the
// fill. The relay observes the new version right away. With the window as built the relay never serves that entry; a
// window of exactly one TTL from the observation serves it for the lag.
func TestProvider_AcceleratedReplicaLag(t *testing.T) {
	t.Parallel()

	const seen = 100 * time.Millisecond // the relay polls the metadata this long after the writer raised the version

	tests := []struct {
		name string
		// lag is how far behind the replica is; the other relay fills the cache at the last moment it is still behind.
		lag time.Duration
	}{
		{name: "no lag", lag: 0},
		{name: "a lag of three seconds", lag: 3 * time.Second},
		{
			name: "a lag that fills the margin of the window",
			lag:  daxInterval + dynamosegment.AcceleratedLagAllowance - time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			rig.dax.lag = tt.lag
			rig.plain.setMetaVersion(segVIP, 1)
			rig.settle(t) // the window of the first token has ended

			memberPK := dynamoproto.MetaPK(segVIP) + "#" + memAlice

			// the writer: the member item and the version item at one instant
			rig.plain.member(segVIP, memAlice)
			rig.plain.setMetaVersion(segVIP, 2)
			written := rig.clock.Now()

			rig.clock.advance(seen)
			require.NoError(t, rig.prov.RefreshMeta(t.Context()))

			// the other relay has not seen the version: its lookup fills the cache while the replica is still behind
			rig.clock.advance(max(tt.lag-seen-time.Millisecond, 0))
			require.NoError(t, rig.dax.ask(t.Context(), memberPK, dynamoproto.SKMember))

			staleUntil := rig.clock.Now().Add(daxTTL)

			// one TTL after the observation: where a window of one TTL would end
			rig.clock.advance(written.Add(seen + daxTTL + time.Second).Sub(rig.clock.Now()))
			require.True(t, rig.clock.Now().Before(staleUntil) || tt.lag == 0, "the stale entry is still cached")

			assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segVIP),
				"inside the window the table answers, the cached absence is never served")

			// the window ends: the cached entry has expired by then
			rig.clock.advance(daxWindow())
			assert.Equal(t, []segment.State{segment.Member}, rig.read(t, segVIP), "after the window DAX answers")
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
	assert.Equal(t, []daxRequest{{keys: 1}}, rig.dax.asked(),
		"DAX saw only the check of Init, one key that cannot exist, and none of the others")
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
			failure: &smithy.GenericAPIError{Code: "RequestLimitExceeded"},
		},
		{
			name:      "the cluster closed the connection: the library names it Unknown",
			wantClass: dynamosegment.ClassUnavailable,
			failure:   &smithy.GenericAPIError{Code: codeUnknown, Message: "unknown error: EOF"},
		},
		{
			name: "the cluster refuses the request", wantClass: dynamosegment.ClassServer,
			failure: &smithy.GenericAPIError{Code: codeDenied},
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
	require.Error(t, rig.prov.Contains(t.Context(), []segment.Lookup{{Segment: segHand, ID: memAlice}}))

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

func (l *logLines) Write(data []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, err := l.buf.Write(data)
	if err != nil {
		return n, fmt.Errorf("log buffer: %w", err)
	}

	return n, nil
}

func (l *logLines) context(t *testing.T) context.Context {
	t.Helper()

	return logctx.With(t.Context(), slog.New(slog.NewJSONHandler(l, nil)))
}

func (l *logLines) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Count(l.buf.String(), "\n")
}

func (l *logLines) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

// The state of the DAX client: counts, the class of the last failure, its time (UTC), and the lookups that bypassed it;
// one log line for a change of state, none for each lookup.
func TestProvider_AcceleratorStatus(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.member(segHand, memAlice)
	rig.plain.member(segVIP, memAlice)
	rig.plain.setMetaVersion(segVIP, 1)

	logs := &logLines{}
	ctx := logs.context(t)
	lookup := func(names ...string) error {
		lookups := make([]segment.Lookup, len(names))
		for i, name := range names {
			lookups[i] = segment.Lookup{Segment: name, ID: memAlice}
		}

		return rig.prov.Contains(ctx, lookups)
	}

	assert.Equal(
		t,
		segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorIdle},
		rig.prov.AcceleratorStatus(),
	)

	require.NoError(t, lookup(segHand))
	require.NoError(t, lookup(segHand, segVIP)) // segVIP: its version was not read, the table answers

	got := rig.prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorStatus{
		Configured: true, State: segment.AcceleratorOK, Requests: 2, Bypassed: 1,
	}, got)
	assert.Zero(t, logs.count(), "a working cluster writes no line")

	rig.dax.fail(errBoom)

	for range 3 {
		require.Error(t, lookup(segHand))
	}

	got = rig.prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorFailing, got.State)
	assert.Equal(t, "unavailable", got.LastFailure)
	assert.Equal(t, map[string]uint64{"unavailable": 3}, got.Failures)
	assert.Equal(t, uint64(5), got.Requests)
	assert.Equal(t, time.UTC, got.FailedAt.Location())
	assert.False(t, got.FailedAt.IsZero())
	assert.Equal(t, 1, logs.count(), "one line when it starts to fail, not one for each lookup")
	assert.Contains(t, logs.text(), `"class":"unavailable"`)

	rig.dax.fail(&smithy.GenericAPIError{Code: codeDenied})
	require.Error(t, lookup(segHand))
	assert.Equal(t, 2, logs.count(), "a new class while failing is a new line")

	rig.dax.fail(nil)
	require.NoError(t, lookup(segHand))
	require.NoError(t, lookup(segHand))

	got = rig.prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorOK, got.State)
	assert.Equal(t, "server", got.LastFailure, "the last failure stays after the recovery")
	assert.Equal(t, 3, logs.count(), "one line when it works again")
	assert.Contains(t, logs.text(), "work again")
}

// The check at the start reads a key that cannot exist through DAX and never fails: a broken cluster is told once.
func TestProvider_InitChecksTheAccelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure   error
		name      string
		wantState string
		wantLines int
	}{
		{name: "the cluster works", wantState: segment.AcceleratorOK, wantLines: 0},
		{name: "the cluster fails", failure: errBoom, wantState: segment.AcceleratorFailing, wantLines: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			rig.dax.fail(tt.failure)

			logs := &logLines{}

			require.NoError(t, rig.prov.Init(logs.context(t)), "the start never waits for DAX to work")
			assert.Equal(t, tt.wantState, rig.prov.AcceleratorStatus().State)
			assert.Equal(t, tt.wantLines, logs.count())
			assert.Equal(t, []daxRequest{{keys: 1}}, rig.dax.asked())
			assert.Equal(t, dynamosegment.ClassNone, rig.prov.Status().LastFailure, "the table is fine")
		})
	}
}

// A connection keeps the counters of its DAX client in one value that the providers of every generation share.
func TestProvider_SharedAcceleratorStats(t *testing.T) {
	t.Parallel()

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()
	plain.member(segHand, memAlice)

	stats := dynamosegment.NewAccelerator()

	for range 2 {
		prov, err := dynamosegment.New(plain, &dynamosegment.Options{
			Table: testTable, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
			Accelerated: newFakeDAX(plain, clk, daxTTL), AcceleratorStats: stats,
			Segments: map[string]dynamosegment.SegmentOptions{segHand: {}},
		})
		require.NoError(t, err)

		require.NoError(t, prov.Contains(t.Context(), []segment.Lookup{{Segment: segHand, ID: memAlice}}))
	}

	assert.Equal(t, uint64(2), stats.Status().Requests)
}

// A provider with no DAX client reports an accelerator that is not configured.
func TestProvider_NoAccelerator(t *testing.T) {
	t.Parallel()

	prov, err := dynamosegment.New(newFake(), &dynamosegment.Options{Table: testTable})
	require.NoError(t, err)

	assert.Equal(t, segment.AcceleratorStatus{}, prov.AcceleratorStatus())
}

// A request that completed counts even when the caller leaves right after it (during the wait to ask the unprocessed
// keys again); the departure is no failure of the cluster.
func TestProvider_AcceleratorCountsARequestTheCallerLeftAfter(t *testing.T) {
	t.Parallel()

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()
	cluster := newFakeDAX(plain, clk, daxTTL)
	cluster.unprocessed = true

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	prov, err := dynamosegment.New(plain, &dynamosegment.Options{
		Table: testTable, Now: clk.Now, LookupTimeout: time.Minute, Accelerated: cluster,
		Wait: func(waitCtx context.Context, _ time.Duration) error {
			cancel() // the caller leaves while the relay waits to ask again

			return waitCtx.Err()
		},
		Segments: map[string]dynamosegment.SegmentOptions{segHand: {}},
	})
	require.NoError(t, err)

	require.Error(t, prov.Contains(ctx, []segment.Lookup{{Segment: segHand, ID: memAlice}}))

	got := prov.AcceleratorStatus()
	assert.Equal(t, uint64(1), got.Requests)
	assert.Empty(t, got.Failures)
	assert.Equal(t, segment.AcceleratorIdle, got.State, "a caller that left says nothing of the cluster")
}

// The request that the product sends to the cluster, for both layouts: the emulator rows send the same one; this
// pins its exact shape on a fake. Real DAX takes a projection with # names.
func TestProvider_AcceleratedRequestProjection(t *testing.T) {
	t.Parallel()

	wantShape := daxShape{
		projection: "#pa, #pb, #pc, #pd, #pe, #pf, #pg, #ph, #pi, #pj, #pk, #pl, #pm",
		names: map[string]string{
			"#pa": "pk", "#pb": "sk", "#pc": "ids", "#pd": "version", "#pe": "updatedAt",
			"#pf": "members", "#pg": "mode", "#ph": "layout", "#pi": "pending",
			"#pj": "format", "#pk": "normalize", "#pl": "maxIdBytes", "#pm": "writer",
		},
	}

	tests := []struct {
		seed    func(*daxRig)
		name    string
		segment string
	}{
		{name: "keys layout", segment: segHand, seed: func(r *daxRig) { r.plain.member(segHand, memAlice) }},
		{name: "set layout", segment: "snap", seed: func(r *daxRig) { r.plain.set("snap", memAlice) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			tt.seed(rig)
			rig.settle(t)

			before := len(rig.dax.projections())

			assert.Equal(t, []segment.State{segment.Member}, rig.read(t, tt.segment))
			assert.Equal(t, []daxShape{wantShape}, rig.dax.projections()[before:])
		})
	}
}

func (l leavingDAX) BatchGetItem(
	context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	l.cancel()

	return nil, &smithy.GenericAPIError{Code: codeUnknown, Message: "unknown error: context canceled"}
}

// A caller that leaves while the DAX client answers with the code Unknown stays canceled: it is no failure of the
// cluster, and the accelerator is not marked failing.
func TestProvider_AcceleratedCallerLeavesWithUnknown(t *testing.T) {
	t.Parallel()

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()
	plain.member(segHand, memAlice)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	prov, err := dynamosegment.New(plain, &dynamosegment.Options{
		Table: testTable, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
		Accelerated: leavingDAX{fakeDAX: newFakeDAX(plain, clk, daxTTL), cancel: cancel},
		Segments:    map[string]dynamosegment.SegmentOptions{segHand: {}},
	})
	require.NoError(t, err)

	lookups := []segment.Lookup{{Segment: segHand, ID: memAlice}}
	err = prov.Contains(ctx, lookups)

	var lookupErr *dynamosegment.LookupError

	require.ErrorAs(t, err, &lookupErr)
	assert.Equal(t, dynamosegment.ClassCanceled, lookupErr.Class)

	status := prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorIdle, status.State, "a caller that left says nothing of the cluster")
	assert.Empty(t, status.Failures)
}

// An item that is read and cannot be decoded (a set item whose ids is not a String Set) is a fault of the data of its
// segment, not of the client that answered: its lookups are unknown and the log names the segment and the client it
// came through, once, but neither client changes state and the health of the connection stays clean, with and without
// a good segment next to it. What does change a state is the client itself failing (DAX or the table).
func TestProvider_AcceleratedItemFailureAttribution(t *testing.T) {
	t.Parallel()

	const (
		segBadDAX    = "setdax"
		segBadTable  = "settable"
		segGoodDAX   = "goodset"
		segGoodTable = "goodtable"
		cycles       = 3
	)

	tests := []struct {
		daxErr         error
		wantErr        error
		name           string
		wantAccelState string
		wantAccelLast  string
		wantHealth     string
		wantClient     string
		lookups        []string
		wantStates     []segment.State
		wantBadLines   int
		wantFailLines  int
		wantTotalLines int
		tableDown      bool
	}{
		{
			name: "bad item of DAX next to a good one, three cycles", lookups: []string{segBadDAX, segGoodDAX},
			wantStates:     []segment.State{segment.Unknown, segment.Member},
			wantAccelState: segment.AcceleratorOK, wantClient: `"client":"dax"`, wantBadLines: 1, wantTotalLines: 1,
		},
		{
			name: "bad item of the table next to a good one of DAX", lookups: []string{segBadTable, segGoodDAX},
			wantStates:     []segment.State{segment.Unknown, segment.Member},
			wantAccelState: segment.AcceleratorOK, wantClient: `"client":"table"`, wantBadLines: 1, wantTotalLines: 1,
		},
		{
			name: "bad item of DAX alone", lookups: []string{segBadDAX},
			wantStates:     []segment.State{segment.Unknown},
			wantAccelState: segment.AcceleratorOK, wantClient: `"client":"dax"`, wantBadLines: 1, wantTotalLines: 1,
		},
		{
			name: "bad item of the table alone", lookups: []string{segBadTable},
			wantStates:     []segment.State{segment.Unknown},
			wantAccelState: segment.AcceleratorIdle, wantClient: `"client":"table"`, wantBadLines: 1, wantTotalLines: 1,
		},
		{
			name:           "a transport error of DAX fails DAX and blames it",
			lookups:        []string{segGoodDAX},
			daxErr:         errBoom,
			wantStates:     []segment.State{segment.Unknown},
			wantErr:        dynamosegment.ErrUnavailable,
			wantAccelState: segment.AcceleratorFailing,
			wantAccelLast:  dynamosegment.ClassUnavailable.String(),
			wantFailLines:  1,
			wantTotalLines: 1,
		},
		{
			name:           "an error of the table fails the table and blames it",
			lookups:        []string{segGoodTable},
			tableDown:      true,
			wantStates:     []segment.State{segment.Unknown},
			wantErr:        dynamosegment.ErrUnavailable,
			wantAccelState: segment.AcceleratorIdle,
			wantHealth:     dynamosegment.ClassUnavailable.String(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
			plain := newFake()
			plain.stamp = clk.Now
			cluster := newFakeDAX(plain, clk, daxTTL)

			for _, name := range []string{segBadDAX, segBadTable} {
				plain.put(dynamoproto.MetaPK(name), dynamoproto.SKSet,
					attrs{dynamoproto.AttrIDs: &types.AttributeValueMemberS{Value: memAlice}})
			}

			plain.set(segGoodDAX, memAlice)
			plain.set(segGoodTable, memAlice)

			prov, err := dynamosegment.New(plain, &dynamosegment.Options{
				Table: testTable, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
				Accelerated: cluster, AcceleratedItemTTL: daxTTL, MetaInterval: daxInterval,
				Segments: map[string]dynamosegment.SegmentOptions{
					segBadDAX:    {Layout: dynamosegment.LayoutSet},
					segGoodDAX:   {Layout: dynamosegment.LayoutSet},
					segBadTable:  {Layout: dynamosegment.LayoutSet, MetaVersion: true}, // version not read: the table
					segGoodTable: {Layout: dynamosegment.LayoutSet, MetaVersion: true},
				},
			})
			require.NoError(t, err)

			cluster.fail(tt.daxErr)

			wantErr := cmp.Or[error](tt.wantErr, dynamosegment.ErrServer)

			if tt.tableDown {
				plain.Fail()
			}

			logs := &logLines{}

			var lookups []segment.Lookup

			for range cycles {
				lookups = lookups[:0]
				for _, name := range tt.lookups {
					lookups = append(lookups, segment.Lookup{Segment: name, ID: memAlice})
				}

				require.ErrorIs(t, prov.Contains(logs.context(t), lookups), wantErr)
			}

			assert.Equal(t, tt.wantStates, states(lookups))
			assert.Equal(t, tt.wantAccelState, prov.AcceleratorStatus().State, "state of DAX")
			assert.Equal(t, tt.wantAccelLast, prov.AcceleratorStatus().LastFailure, "last failure of DAX")
			assert.Equal(t, tt.wantHealth, prov.Health().Failure, "health of the connection")
			assert.Equal(t, tt.wantBadLines, lineCount(logs, "is not a String Set"), "lines for the bad item")
			assert.Equal(t, tt.wantFailLines, lineCount(logs, "are failing"), "lines for the state of DAX")
			assert.Zero(t, lineCount(logs, "work again"), "DAX never changed state")
			assert.Equal(t, tt.wantTotalLines, logs.count(), "lines in all")

			if tt.wantClient != "" {
				assert.Contains(t, logs.text(), tt.wantClient)
			}
		})
	}
}
