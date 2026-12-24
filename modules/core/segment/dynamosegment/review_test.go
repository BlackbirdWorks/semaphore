package dynamosegment_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	nameString    = "a string"
	nameList      = "a list"
	nameNumberSet = "a number set"
	classServer   = "server"
	segKeyed      = "keyed"
)

type windowClock struct {
	now time.Time
	mu  sync.Mutex
}

// syncBuffer is a log sink that many goroutines write at once.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// setItem writes the set item of the segment gamma with the given ids attribute (none for nil).
func setItem(fake *fakeClient, ids types.AttributeValue) {
	more := attrs{}
	if ids != nil {
		more[dynamoproto.AttrIDs] = ids
	}

	fake.put(dynamoproto.MetaPK(segGamma), dynamoproto.SKSet, more)
}

// An ids that is present and is not a String Set is an error (as WRONGTYPE on Valkey), an absent ids is an empty set.
func TestProvider_Contains_IDsOfAnotherType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ids       types.AttributeValue
		wantFails map[string]uint64
		name      string
		want      segment.State
		wantErr   bool
	}{
		{name: nameString, ids: &types.AttributeValueMemberS{Value: memAlice}, want: segment.Unknown, wantErr: true,
			wantFails: map[string]uint64{classServer: 1}},
		{name: nameList, ids: &types.AttributeValueMemberL{Value: []types.AttributeValue{
			&types.AttributeValueMemberS{Value: memAlice}}}, want: segment.Unknown, wantErr: true,
			wantFails: map[string]uint64{classServer: 1}},
		{name: nameNumberSet, ids: &types.AttributeValueMemberNS{Value: []string{"1"}}, want: segment.Unknown,
			wantErr: true, wantFails: map[string]uint64{classServer: 1}},
		{
			name:      "a number",
			ids:       num(1),
			want:      segment.Unknown,
			wantErr:   true,
			wantFails: map[string]uint64{classServer: 1},
		},
		{name: "absent: an empty set", ids: nil, want: segment.NotMember, wantFails: map[string]uint64{}},
		{name: "NULL: an empty set", ids: &types.AttributeValueMemberNULL{Value: true}, want: segment.NotMember,
			wantFails: map[string]uint64{}},
		{name: "an empty list is a wrong type", ids: &types.AttributeValueMemberL{}, want: segment.Unknown,
			wantErr: true, wantFails: map[string]uint64{classServer: 1}},
		{name: "a string set", ids: &types.AttributeValueMemberSS{Value: []string{memAlice}}, want: segment.Member,
			wantFails: map[string]uint64{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			setItem(fake, tt.ids)

			prov, counters := newProvider(t, fake, &dynamosegment.Options{
				Segments:   map[string]dynamosegment.SegmentOptions{segGamma: {Layout: dynamosegment.LayoutSet}},
				MissingKey: dynamosegment.MissingUnknown,
			})
			lookups := []segment.Lookup{{Segment: segGamma, ID: memAlice}}

			err := prov.Contains(t.Context(), lookups)

			assert.Equal(t, []segment.State{tt.want}, states(lookups))
			assert.Equal(t, tt.wantFails, counters.Snapshot().Failures)

			if tt.wantErr {
				require.ErrorIs(t, err, dynamosegment.ErrServer)
				assert.Equal(t, dynamosegment.ClassServer, prov.Status().LastFailure)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// The snapshot side: a pull of an item whose ids is of another type fails (the holder keeps its last good set); an
// item with no ids is an empty set; Size reports the failure.
func TestProvider_Members_IDsOfAnotherType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ids         types.AttributeValue
		name        string
		wantErr     bool
		wantMissing bool
	}{
		{name: nameString, ids: &types.AttributeValueMemberS{Value: memAlice}, wantErr: true},
		{name: nameList, ids: &types.AttributeValueMemberL{}, wantErr: true},
		{name: nameNumberSet, ids: &types.AttributeValueMemberNS{Value: []string{"1"}}, wantErr: true},
		{name: "absent: an empty set", ids: nil},
		{name: "NULL: an empty set", ids: &types.AttributeValueMemberNULL{Value: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			setItem(fake, tt.ids)

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments: map[string]dynamosegment.SegmentOptions{segGamma: {Layout: dynamosegment.LayoutSet}},
			})

			ids, err := collect(prov, segGamma)
			size, sizeErr := prov.Size(t.Context(), segGamma)

			assert.Empty(t, ids)
			assert.Zero(t, size)

			if tt.wantErr {
				require.ErrorIs(t, err, dynamosegment.ErrServer)
				require.ErrorIs(t, sizeErr, dynamosegment.ErrServer)

				return
			}

			require.NoError(t, err)
			require.NoError(t, sizeErr)
		})
	}
}

// The wrong type is logged once for a segment while it lasts, not at every evaluation, and again after it was fixed.
func TestProvider_Contains_WrongTypeIsLoggedOnce(t *testing.T) {
	t.Parallel()

	fake := newFake()
	setItem(fake, &types.AttributeValueMemberS{Value: memAlice})

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{segGamma: {Layout: dynamosegment.LayoutSet}},
	})

	var out bytes.Buffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&out, nil)))
	ask := func() {
		//nolint:errcheck // test checks state or concurrency; return error not under test
		_ = prov.Contains(ctx, []segment.Lookup{{Segment: segGamma, ID: memAlice}})
	}

	ask()
	ask()
	ask()

	assert.Equal(t, 1, strings.Count(out.String(), "not a String Set"))

	setItem(fake, &types.AttributeValueMemberSS{Value: []string{memAlice}})
	ask()
	setItem(fake, &types.AttributeValueMemberS{Value: memAlice})
	ask()

	assert.Equal(t, 2, strings.Count(out.String(), "not a String Set"), "a new fault is reported again")
}

// Every asked key ends answered or failed: a response with an item or an unprocessed entry whose key cannot be read
// fails the keys of the chunk that have no item.
func TestProvider_Contains_MalformedResponse(t *testing.T) {
	t.Parallel()

	noKey := attrs{"other": &types.AttributeValueMemberS{Value: "x"}}

	tests := []struct {
		setup func(f *fakeClient)
		name  string
	}{
		{name: "an item with no key", setup: func(f *fakeClient) { f.extraItems = []attrs{noKey} }},
		{name: "an unprocessed entry with no key", setup: func(f *fakeClient) { f.extraUnproc = []attrs{noKey} }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.member(segBeta, memAlice)
			tt.setup(fake)

			prov, counters := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})
			lookups := []segment.Lookup{{Segment: segBeta, ID: memAlice}, {Segment: segBeta, ID: memBob}}

			err := prov.Contains(t.Context(), lookups)

			require.ErrorIs(t, err, dynamosegment.ErrProtocol)
			// the present key keeps its answer, the one that only an absence would answer is not "not a member"
			assert.Equal(t, []segment.State{segment.Member, segment.Unknown}, states(lookups))
			assert.Equal(t, map[string]uint64{"protocol": 1}, counters.Snapshot().Failures)
		})
	}
}

func (c *windowClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *windowClock) advance(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(by)
}

func (f *fakeClient) lastConsistent() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.consistents[len(f.consistents)-1]
}

// After a followed version changes, the members of that segment are read consistently for one metadata interval; the
// metadata itself is always read consistently; a lower version is a change too.
func TestProvider_ConsistentWindow(t *testing.T) {
	t.Parallel()

	const interval = 10 * time.Second

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	fake := newFake()
	fake.member(segVIP, memAlice)
	fake.member(segOther, memAlice)

	prov, counters := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{
			segVIP: {MetaVersion: true}, segOther: {MetaVersion: true}, "plain": {},
		},
		MetaInterval: interval, Now: clk.Now,
	})
	ctx := t.Context()
	read := func(names ...string) {
		lookups := make([]segment.Lookup, len(names))
		for i, name := range names {
			lookups[i] = segment.Lookup{Segment: name, ID: memAlice}
		}

		require.NoError(t, prov.Contains(ctx, lookups))
	}

	fake.setMetaVersion(segVIP, 5)
	fake.setMetaVersion(segOther, 1)
	require.NoError(t, prov.RefreshMeta(ctx))
	assert.True(t, fake.lastConsistent(), "the metadata read is always consistent")

	read(segVIP)
	assert.True(t, fake.lastConsistent(), "the first token opens the window too")

	clk.advance(interval)
	read(segVIP)
	assert.False(t, fake.lastConsistent(), "before any change: the read is eventually consistent")
	assert.Equal(t, uint64(1), counters.Snapshot().ConsistentWindow, "only the first window counted")

	fake.setMetaVersion(segVIP, 6)
	require.NoError(t, prov.RefreshMeta(ctx))
	read(segVIP)
	assert.True(t, fake.lastConsistent(), "inside the window")
	assert.Equal(t, uint64(2), counters.Snapshot().ConsistentWindow)

	read(segVIP, segOther, "plain")
	assert.True(t, fake.lastConsistent(), "one call that mixes segments is consistent as a whole")

	read(segOther)
	assert.False(t, fake.lastConsistent(), "a segment that did not change reads as before")

	clk.advance(interval)
	read(segVIP)
	assert.False(t, fake.lastConsistent(), "after the window")

	// a version that goes down (a restored table) is a change, never ignored
	before, err := prov.Version(ctx, segVIP)
	require.NoError(t, err)

	fake.setMetaVersion(segVIP, 2)
	require.NoError(t, prov.RefreshMeta(ctx))

	after, err := prov.Version(ctx, segVIP)
	require.NoError(t, err)
	assert.NotEqual(t, before, after)

	read(segVIP)
	assert.True(t, fake.lastConsistent(), "a lower version opens the window")

	// a deleted metadata item is a change too
	clk.advance(interval)
	fake.remove(dynamoproto.MetaPK(segVIP), dynamoproto.SKMeta)
	require.NoError(t, prov.RefreshMeta(ctx))
	read(segVIP)
	assert.True(t, fake.lastConsistent(), "a deleted item opens the window")
}

// A connection with consistentRead true reads consistently always and counts no window read.
func TestProvider_ConsistentWindow_AlwaysConsistent(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.member(segVIP, memAlice)
	fake.setMetaVersion(segVIP, 1)

	prov, counters := newProvider(t, fake, &dynamosegment.Options{
		Segments:       map[string]dynamosegment.SegmentOptions{segVIP: {MetaVersion: true}},
		ConsistentRead: true,
	})

	require.NoError(t, prov.RefreshMeta(t.Context()))
	fake.setMetaVersion(segVIP, 2)
	require.NoError(t, prov.RefreshMeta(t.Context()))
	require.NoError(t, prov.Contains(t.Context(), []segment.Lookup{{Segment: segVIP, ID: memAlice}}))

	assert.True(t, fake.lastConsistent())
	assert.Zero(t, counters.Snapshot().ConsistentWindow)
}

// Metadata is read in the background for every configured segment (for format and writer-setting hints), while a
// connection with no segments reads nothing.
func TestProvider_RefreshMeta_ReadsFollowersOnly(t *testing.T) {
	t.Parallel()

	fake := newFake()
	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{
			segVIP: {MetaVersion: true}, segKeyed: {VersionKey: "ver#keyed", MetaVersion: true}, "plain": {},
		},
	})

	require.NoError(t, prov.RefreshMeta(t.Context()))
	assert.Equal(t, []int{3}, fake.batches, "all three configured segments are read for format and hints")

	none, _ := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly("plain")})
	before := fake.calls()

	require.NoError(t, none.RefreshMeta(t.Context()))
	assert.Equal(t, before+1, fake.calls(), "periodic read checks format for non-follower segments")

	require.NoError(t, none.Init(t.Context()))
	assert.Equal(t, before+2, fake.calls(), "Init reads metadata to check the table once")

	fake.Fail()
	require.ErrorIs(t, none.Init(t.Context()), dynamosegment.ErrUnavailable)
}

// The unprocessed keys are asked again after a jittered wait that doubles, at most twice, and the wait ends with the
// call.
func TestProvider_Contains_UnprocessedBackoff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		waitErr   error
		wantErr   error
		name      string
		leave     []int
		wantWaits []time.Duration
		wantTrips int
		wantState segment.State
	}{
		{name: "answered on the third request", leave: []int{1, 1}, wantState: segment.Member,
			wantWaits: []time.Duration{dynamosegment.UnprocessedBackoff / 2, dynamosegment.UnprocessedBackoff},
			wantTrips: 3},
		{name: "unprocessed after two re-asks", leave: []int{1, 1, 1}, wantState: segment.Unknown,
			wantWaits: []time.Duration{dynamosegment.UnprocessedBackoff / 2, dynamosegment.UnprocessedBackoff},
			wantTrips: 3, wantErr: dynamosegment.ErrUnavailable},
		{name: "the call ends in the wait", leave: []int{1, 1}, waitErr: context.DeadlineExceeded,
			wantState: segment.Unknown, wantWaits: []time.Duration{dynamosegment.UnprocessedBackoff / 2},
			wantTrips: 1, wantErr: dynamosegment.ErrTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.member(segBeta, memAlice)
			fake.leave = tt.leave

			var waits []time.Duration

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments: keysOnly(segBeta), Jitter: func() float64 { return 0 },
				Wait: func(_ context.Context, d time.Duration) error {
					waits = append(waits, d)

					return tt.waitErr
				},
			})
			lookups := []segment.Lookup{{Segment: segBeta, ID: memAlice}}

			err := prov.Contains(t.Context(), lookups)

			assert.Equal(t, []segment.State{tt.wantState}, states(lookups))
			assert.Equal(t, tt.wantWaits, waits)
			assert.Equal(t, tt.wantTrips, fake.calls())

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// One call has at most MaxParallelChunks requests in flight, however many chunks it needs.
func TestProvider_Contains_BoundedFanOut(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fake := newFake()
		prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})
		entered := fake.Hang()

		lookups := make([]segment.Lookup, 10*dynamoproto.MaxBatchKeys)
		for i := range lookups {
			lookups[i] = segment.Lookup{Segment: segBeta, ID: "id" + strconv.Itoa(i)}
		}

		done := make(chan error, 1)

		go func() { done <- prov.Contains(context.Background(), lookups) }()

		synctest.Wait()
		assert.Len(t, entered, dynamosegment.MaxParallelChunks, "the fifth request waits for a free place")

		fake.Release()
		require.NoError(t, <-done)
		assert.Equal(t, 10, fake.calls())
	})
}

// The lookups are bound by the lookup timeout, not by the timeout of the other calls; it ends as a timeout.
func TestProvider_Contains_LookupTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fake := newFake()
		prov, counters := newProvider(t, fake, &dynamosegment.Options{
			Segments: keysOnly(segBeta), LookupTimeout: 50 * time.Millisecond, Timeout: time.Minute,
		})
		fake.Hang()

		started := time.Now()
		lookups := []segment.Lookup{{Segment: segBeta, ID: memAlice}}

		err := prov.Contains(context.Background(), lookups)

		require.ErrorIs(t, err, dynamosegment.ErrTimeout)
		assert.Equal(t, 50*time.Millisecond, time.Since(started))
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
		assert.Equal(t, map[string]uint64{"timeout": 1}, counters.Snapshot().Failures)
	})
}

// A caller whose deadline passes during the call gets an error that matches DeadlineExceeded, for a lookup and for the
// metadata read and the version that carries it.
func TestProvider_CallerDeadlineDuringTheCall(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fake := newFake()
		fake.member(segVIP, memAlice)
		fake.setMetaVersion(segVIP, 1)

		prov, _ := newProvider(t, fake, &dynamosegment.Options{
			Segments:      map[string]dynamosegment.SegmentOptions{segVIP: {MetaVersion: true}},
			LookupTimeout: time.Minute, Timeout: time.Minute,
		})
		fake.Hang()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		err := prov.Contains(ctx, []segment.Lookup{{Segment: segVIP, ID: memAlice}})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, context.Canceled)

		ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel2()

		err = prov.RefreshMeta(ctx2)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		_, err = prov.Version(context.Background(), segVIP)
		require.ErrorIs(t, err, context.DeadlineExceeded, "the version carries the failure of the read")
	})
}

// A canceled context ends Version also when the metadata is cached.
func TestProvider_Version_CanceledContext(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.setMetaVersion(segVIP, 1)

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{segVIP: {MetaVersion: true}},
	})
	require.NoError(t, prov.RefreshMeta(t.Context()))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := prov.Version(ctx, segVIP)
	require.ErrorIs(t, err, context.Canceled)

	token, err := prov.Version(t.Context(), segVIP)
	require.NoError(t, err)
	assert.NotEmpty(t, token)
}

// A pull that works after a failed one records the recovery in the health.
func TestProvider_Members_RecordsRecovery(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.set(segGamma, memAlice)
	fake.failQueryAt = 1

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{segGamma: {Layout: dynamosegment.LayoutSet}},
	})

	_, err := collect(prov, segGamma)
	require.ErrorIs(t, err, dynamosegment.ErrUnavailable)
	assert.Equal(t, dynamosegment.ClassUnavailable, prov.Status().LastFailure)

	ids, err := collect(prov, segGamma)
	require.NoError(t, err)
	assert.Equal(t, []string{memAlice}, ids)
	assert.Equal(t, segment.Health{Ready: true}, prov.Health())
}

// A malformed response in one round and a failure in the next: the key that was never answered is Unknown, not absent,
// and the call ends as the more severe class of the two (the timeout of the round, not the malformed response).
func TestProvider_Contains_MalformedThenFailedRetry(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.member(segBeta, "zzz")
	fake.leave = []int{1}
	fake.extraItems = []attrs{{"other": &types.AttributeValueMemberS{Value: "x"}}}

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: keysOnly(segBeta),
		Wait:     func(context.Context, time.Duration) error { return context.DeadlineExceeded },
	})
	lookups := []segment.Lookup{{Segment: segBeta, ID: "aaa"}, {Segment: segBeta, ID: "zzz"}}

	err := prov.Contains(t.Context(), lookups)

	require.ErrorIs(t, err, dynamosegment.ErrTimeout)
	assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, states(lookups))
}

// noWait is the wait of the tests that do not look at the backoff.
func noWait(context.Context, time.Duration) error { return nil }

func (s *syncBuffer) Write(data []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, err := s.buf.Write(data)
	if err != nil {
		return n, fmt.Errorf("log sink: %w", err)
	}

	return n, nil
}

func (s *syncBuffer) count(text string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return strings.Count(s.buf.String(), text)
}

// 32 callers look up a segment whose item is of the wrong type while Status is read, and then while the provider is
// stopped: the fault is logged once (not once for each caller, not never), and nothing races (run with -race).
func TestProvider_Contains_ConcurrentLookupsStatusAndShutdown(t *testing.T) {
	t.Parallel()

	const callers = 32

	fake := newFake()
	setItem(fake, &types.AttributeValueMemberS{Value: memAlice})

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{segGamma: {Layout: dynamosegment.LayoutSet}},
	})

	var out syncBuffer

	ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(&out, nil)))

	run := func(stop func()) {
		var wg sync.WaitGroup

		start := make(chan struct{})

		for range callers {
			wg.Go(func() {
				<-start

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(ctx, []segment.Lookup{{Segment: segGamma, ID: memAlice}})
				_ = prov.Status()
			})
		}

		wg.Go(func() {
			<-start

			stop()
		})

		close(start)
		wg.Wait()
	}

	run(func() { _ = prov.Status() })
	assert.Equal(t, 1, out.count("not a String Set"), "reported once for the segment, however many callers")

	run(func() { assert.NoError(t, prov.Shutdown(ctx)) })
	assert.Equal(t, 1, out.count("not a String Set"), "a stopped provider reports nothing new")
	assert.True(t, prov.Status().Closed)
}
