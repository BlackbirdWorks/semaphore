package dynamosegment_test

import (
	"cmp"
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

const (
	segBeta  = "beta"
	segGamma = "gamma"
	memCarol = "carol"
	segSets  = "sets"
	attrVer  = "version"
	segVIP   = "vip"
	segOther = "other"
	memAlice = "alice"
	memBob   = "bob"
)

func newProvider(
	t *testing.T, fake *fakeClient, opts *dynamosegment.Options,
) (*dynamosegment.Provider, *dynamosegment.Counters) {
	t.Helper()

	counters := &dynamosegment.Counters{}
	opts.Table, opts.Observer = testTable, counters
	opts.LookupTimeout = cmp.Or(opts.LookupTimeout, time.Minute) // the answers are tested here, not the timing

	if opts.Wait == nil {
		opts.Wait = noWait
	}

	prov, err := dynamosegment.New(fake, opts)
	require.NoError(t, err)

	return prov, counters
}

func states(lookups []segment.Lookup) []segment.State {
	out := make([]segment.State, len(lookups))
	for i := range lookups {
		out[i] = lookups[i].State
	}

	return out
}

func keysOnly(names ...string) map[string]dynamosegment.SegmentOptions {
	out := map[string]dynamosegment.SegmentOptions{}
	for _, name := range names {
		out[name] = dynamosegment.SegmentOptions{}
	}

	return out
}

const (
	segLenient = "lenient"
	segPlain   = "plain"
	segHeld    = "held"
)

func TestProvider_Contains(t *testing.T) {
	t.Parallel()

	gammaSet := map[string]dynamosegment.SegmentOptions{segGamma: {Layout: dynamosegment.LayoutSet}}

	tests := []struct {
		setup      func(f *fakeClient)
		name       string
		lookups    []segment.Lookup
		want       []segment.State
		opts       dynamosegment.Options
		wantTrips  uint64
		wantErrCls dynamosegment.Class
	}{
		{
			name:      "keys layout: a member item and none, one call",
			opts:      dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:     func(f *fakeClient) { f.member(segBeta, memAlice) },
			lookups:   []segment.Lookup{{Segment: segBeta, ID: memAlice}, {Segment: segBeta, ID: memBob}},
			want:      []segment.State{segment.Member, segment.NotMember},
			wantTrips: 1,
		},
		{
			name:      "a keys segment with no item at all is no member, whatever the missing key",
			opts:      dynamosegment.Options{MissingKey: dynamosegment.MissingUnknown, Segments: keysOnly(segBeta)},
			setup:     func(*fakeClient) {},
			lookups:   []segment.Lookup{{Segment: segBeta, ID: memAlice}},
			want:      []segment.State{segment.NotMember},
			wantTrips: 1,
		},
		{
			name:      "id with hashes in it",
			opts:      dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:     func(f *fakeClient) { f.member(segBeta, "a#b#c") },
			lookups:   []segment.Lookup{{Segment: segBeta, ID: "a#b#c"}, {Segment: segBeta, ID: "a"}},
			want:      []segment.State{segment.Member, segment.NotMember},
			wantTrips: 1,
		},
		{
			name:      "set layout reads the one item of the segment",
			opts:      dynamosegment.Options{Segments: gammaSet},
			setup:     func(f *fakeClient) { f.set(segGamma, memAlice, memCarol) },
			lookups:   []segment.Lookup{{Segment: segGamma, ID: memCarol}, {Segment: segGamma, ID: memBob}},
			want:      []segment.State{segment.Member, segment.NotMember},
			wantTrips: 1,
		},
		{
			name:      "a set with no item is a segment that does not exist: not a member by default",
			opts:      dynamosegment.Options{Segments: gammaSet},
			setup:     func(*fakeClient) {},
			lookups:   []segment.Lookup{{Segment: segGamma, ID: memCarol}},
			want:      []segment.State{segment.NotMember},
			wantTrips: 1,
		},
		{
			name:      "missingKey unknown: a set with no item is unknown, a set without the id is not a member",
			opts:      dynamosegment.Options{MissingKey: dynamosegment.MissingUnknown, Segments: gammaSet},
			setup:     func(*fakeClient) {},
			lookups:   []segment.Lookup{{Segment: segGamma, ID: memCarol}},
			want:      []segment.State{segment.Unknown},
			wantTrips: 1,
		},
		{
			name: "missingKey unknown: the item exists",
			opts: dynamosegment.Options{MissingKey: dynamosegment.MissingUnknown, Segments: gammaSet},
			setup: func(f *fakeClient) {
				f.set(segGamma, memAlice)
			},
			lookups:   []segment.Lookup{{Segment: segGamma, ID: memCarol}},
			want:      []segment.State{segment.NotMember},
			wantTrips: 1,
		},
		{
			name: "a keys and a set segment in one evaluation: one call",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{
				"keys": {}, segSets: {Layout: dynamosegment.LayoutSet},
			}},
			setup: func(f *fakeClient) {
				f.member("keys", "a")
				f.set(segSets, "b")
			},
			lookups: []segment.Lookup{
				{Segment: "keys", ID: "a"}, {Segment: segSets, ID: "b"}, {Segment: segSets, ID: "a"},
			},
			want:      []segment.State{segment.Member, segment.Member, segment.NotMember},
			wantTrips: 1,
		},
		{
			name: "segments that read a missing item differently: one call, each answers by its own rule",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{
				segLenient: {Layout: dynamosegment.LayoutSet, MissingKey: dynamosegment.MissingNotMember},
				"strict":   {Layout: dynamosegment.LayoutSet, MissingKey: dynamosegment.MissingUnknown},
				segPlain:   {Layout: dynamosegment.LayoutSet},
				"keyed":    {MissingKey: dynamosegment.MissingUnknown},
				segHeld:    {Layout: dynamosegment.LayoutSet, MissingKey: dynamosegment.MissingUnknown},
			}},
			setup: func(f *fakeClient) { f.set(segHeld, "b") },
			lookups: []segment.Lookup{
				{Segment: segLenient, ID: "a"}, {Segment: "strict", ID: "a"}, {Segment: segPlain, ID: "a"},
				{Segment: "keyed", ID: "a"}, {Segment: segHeld, ID: "a"}, {Segment: segHeld, ID: "b"},
			},
			want: []segment.State{
				segment.NotMember, segment.Unknown, segment.NotMember, segment.NotMember, segment.NotMember,
				segment.Member,
			},
			wantTrips: 1,
		},
		{
			name: "the missing key of a segment wins over the one of the options",
			opts: dynamosegment.Options{
				MissingKey: dynamosegment.MissingUnknown,
				Segments: map[string]dynamosegment.SegmentOptions{
					segLenient: {Layout: dynamosegment.LayoutSet, MissingKey: dynamosegment.MissingNotMember},
					"inherits": {Layout: dynamosegment.LayoutSet},
				},
			},
			setup:     func(*fakeClient) {},
			lookups:   []segment.Lookup{{Segment: segLenient, ID: "a"}, {Segment: "inherits", ID: "a"}},
			want:      []segment.State{segment.NotMember, segment.Unknown},
			wantTrips: 1,
		},
		{
			name:    "empty and broken ids are not members and cost no request",
			opts:    dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:   func(*fakeClient) {},
			lookups: []segment.Lookup{{Segment: segBeta, ID: ""}, {Segment: segBeta, ID: "\xff"}},
			want:    []segment.State{segment.NotMember, segment.NotMember},
		},
		{
			name:    "an id over the limit is unknown",
			opts:    dynamosegment.Options{MaxIDBytes: 4, Segments: keysOnly(segBeta)},
			setup:   func(*fakeClient) {},
			lookups: []segment.Lookup{{Segment: segBeta, ID: "abcde"}},
			want:    []segment.State{segment.Unknown},
		},
		{
			name:    "a segment that is not configured is unknown",
			opts:    dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:   func(*fakeClient) {},
			lookups: []segment.Lookup{{Segment: segOther, ID: "a"}},
			want:    []segment.State{segment.Unknown},
		},
		{
			name:       "a refused call leaves every lookup unknown",
			opts:       dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:      func(f *fakeClient) { f.failBatch = &smithy.GenericAPIError{Code: codeDenied} },
			lookups:    []segment.Lookup{{Segment: segBeta, ID: "a"}},
			want:       []segment.State{segment.Unknown},
			wantTrips:  1,
			wantErrCls: dynamosegment.ClassServer,
		},
		{
			name:       "the table that answers with the code Unknown is a reply: the class stays server",
			opts:       dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:      func(f *fakeClient) { f.failBatch = &smithy.GenericAPIError{Code: codeUnknown} },
			lookups:    []segment.Lookup{{Segment: segBeta, ID: "a"}},
			want:       []segment.State{segment.Unknown},
			wantTrips:  1,
			wantErrCls: dynamosegment.ClassServer,
		},
		{
			name:       "a throttle is unavailable",
			opts:       dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:      func(f *fakeClient) { f.failBatch = &smithy.GenericAPIError{Code: "ThrottlingException"} },
			lookups:    []segment.Lookup{{Segment: segBeta, ID: "a"}},
			want:       []segment.State{segment.Unknown},
			wantTrips:  1,
			wantErrCls: dynamosegment.ClassUnavailable,
		},
		{
			name:       "a transport error is unavailable",
			opts:       dynamosegment.Options{Segments: keysOnly(segBeta)},
			setup:      func(f *fakeClient) { f.failBatch = errBoom },
			lookups:    []segment.Lookup{{Segment: segBeta, ID: "a"}},
			want:       []segment.State{segment.Unknown},
			wantTrips:  1,
			wantErrCls: dynamosegment.ClassUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			tt.setup(fake)

			prov, counters := newProvider(t, fake, &tt.opts)
			err := prov.Contains(context.Background(), tt.lookups)

			assert.Equal(t, tt.want, states(tt.lookups))

			if tt.wantErrCls == dynamosegment.ClassNone {
				require.NoError(t, err)
			} else {
				var lookupErr *dynamosegment.LookupError

				require.ErrorAs(t, err, &lookupErr)
				assert.Equal(t, tt.wantErrCls, lookupErr.Class)
				assert.NotContains(t, err.Error(), "dynamodb.example")
			}

			assert.Equal(t, tt.wantTrips, counters.Snapshot().RoundTrips)
		})
	}
}

// TestProvider_Contains_RoundTrips asserts that all the lookups of an evaluation are one call, for any number of
// segments of both layouts.
func TestProvider_Contains_RoundTrips(t *testing.T) {
	t.Parallel()

	for _, count := range []int{1, 3, 10} {
		t.Run(strconv.Itoa(count)+" segments", func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			segs := map[string]dynamosegment.SegmentOptions{}
			lookups := make([]segment.Lookup, 0, 2*count)

			for i := range count {
				name := "seg" + strconv.Itoa(i)
				lookups = append(
					lookups,
					segment.Lookup{Segment: name, ID: "u1"},
					segment.Lookup{Segment: name, ID: "u2"},
				)

				if i%2 == 0 {
					segs[name] = dynamosegment.SegmentOptions{}
					fake.member(name, "u1")
				} else {
					segs[name] = dynamosegment.SegmentOptions{Layout: dynamosegment.LayoutSet}
					fake.set(name, "u1")
				}
			}

			prov, counters := newProvider(t, fake, &dynamosegment.Options{Segments: segs})

			require.NoError(t, prov.Contains(context.Background(), lookups))
			require.NoError(t, prov.Contains(context.Background(), lookups))

			for i := 0; i < len(lookups); i += 2 {
				assert.Equal(t, segment.Member, lookups[i].State)
				assert.Equal(t, segment.NotMember, lookups[i+1].State)
			}

			stats := counters.Snapshot()
			assert.Equal(t, uint64(2), stats.Calls)
			assert.Equal(t, uint64(2), stats.RoundTrips) // one for each evaluation
			assert.Equal(t, uint64(2*2*count), stats.Answered)
			assert.Len(t, fake.batches, 2)
		})
	}
}

func TestProvider_Contains_Chunks(t *testing.T) {
	t.Parallel()

	fake := newFake()
	lookups := make([]segment.Lookup, 0, 500)

	for i := range 250 {
		id := "u" + strconv.Itoa(i)
		lookups = append(lookups, segment.Lookup{Segment: segBeta, ID: id}, segment.Lookup{Segment: segBeta, ID: id})

		if i%2 == 0 {
			fake.member(segBeta, id)
		}
	}

	prov, counters := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})
	require.NoError(t, prov.Contains(context.Background(), lookups))

	assert.False(t, fake.sawTooBig.Load())
	assert.Equal(
		t,
		uint64(3),
		counters.Snapshot().RoundTrips,
	) // 250 distinct keys: 3 chunks, the one case of more than one

	for i := range 250 {
		want := segment.NotMember
		if i%2 == 0 {
			want = segment.Member
		}

		assert.Equal(t, want, lookups[2*i].State)
		assert.Equal(t, want, lookups[2*i+1].State)
	}
}

func TestProvider_Contains_Unprocessed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		leave      []int
		want       []segment.State
		wantTrips  uint64
		wantErrCls dynamosegment.Class
	}{
		{name: "none", want: []segment.State{segment.Member, segment.Member}, wantTrips: 1},
		{
			name:      "asked again once",
			leave:     []int{1},
			want:      []segment.State{segment.Member, segment.Member},
			wantTrips: 2,
		},
		{
			name: "asked again twice", leave: []int{1, 1},
			want: []segment.State{segment.Member, segment.Member}, wantTrips: 3,
		},
		{
			name: "still unprocessed after the rounds is unknown, never a non member", leave: []int{1, 1, 1},
			want: []segment.State{segment.Member, segment.Unknown}, wantTrips: 3,
			wantErrCls: dynamosegment.ClassUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.member(segBeta, "a")
			fake.member(segBeta, "b")
			fake.leave = tt.leave

			prov, counters := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})

			lookups := []segment.Lookup{{Segment: segBeta, ID: "a"}, {Segment: segBeta, ID: "b"}}
			err := prov.Contains(context.Background(), lookups)

			assert.Equal(t, tt.want, states(lookups))
			assert.Equal(t, tt.wantTrips, counters.Snapshot().RoundTrips)

			if tt.wantErrCls == dynamosegment.ClassNone {
				require.NoError(t, err)

				return
			}

			var lookupErr *dynamosegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantErrCls, lookupErr.Class)
			assert.ErrorIs(t, err, dynamosegment.ErrUnavailable)
		})
	}
}

func TestProvider_Contains_Closed(t *testing.T) {
	t.Parallel()

	prov, _ := newProvider(t, newFake(), &dynamosegment.Options{Segments: keysOnly(segBeta)})
	require.NoError(t, prov.Shutdown(context.Background()))
	require.NoError(t, prov.Shutdown(context.Background()))

	lookups := []segment.Lookup{{Segment: segBeta, ID: "a", State: segment.Member}}

	require.ErrorIs(t, prov.Contains(context.Background(), lookups), dynamosegment.ErrClosed)
	assert.Equal(t, segment.Unknown, lookups[0].State)
	require.ErrorIs(t, prov.Init(context.Background()), dynamosegment.ErrClosed)
	require.ErrorIs(t, prov.RefreshMeta(context.Background()), dynamosegment.ErrClosed)
	assert.True(t, prov.Status().Closed)
	assert.True(t, prov.Health().Closed)
}

func TestProvider_Contains_Canceled(t *testing.T) {
	t.Parallel()

	fake := newFake()
	prov, counters := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	lookups := []segment.Lookup{{Segment: segBeta, ID: "a"}}
	err := prov.Contains(ctx, lookups)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	assert.Empty(t, fake.batches)
	assert.Equal(t, uint64(1), counters.Snapshot().Canceled)
	require.NoError(t, prov.Contains(context.Background(), nil))
}

func TestProvider_Health(t *testing.T) {
	t.Parallel()

	fake := newFake()
	prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})

	assert.Equal(t, segment.Health{}, prov.Health())

	lookups := []segment.Lookup{{Segment: segBeta, ID: "a"}}

	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, segment.Health{Ready: true}, prov.Health())

	fake.failBatch = errBoom

	require.Error(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, segment.Health{Ready: true, Failure: "unavailable"}, prov.Health())
	assert.Equal(t, dynamosegment.ClassUnavailable, prov.Status().LastFailure)
}

func TestProvider_RefreshMeta_BadItem(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.meta("bad", attrs{attrVer: &types.AttributeValueMemberS{Value: "x"}})
	fake.meta("good", attrs{attrVer: num(2)})

	following := map[string]dynamosegment.SegmentOptions{"bad": {MetaVersion: true}, "good": {MetaVersion: true}}
	prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: following})

	err := prov.RefreshMeta(context.Background())
	require.ErrorIs(t, err, dynamosegment.ErrBadMeta)
	assert.NotContains(t, err.Error(), "x\"")

	_, badFound := prov.MetaOf("bad")
	_, goodFound := prov.MetaOf("good")

	assert.False(t, badFound)
	assert.True(t, goodFound)

	// the bad one is read as absent, reported once
	require.NoError(t, prov.RefreshMeta(context.Background()))
	require.NoError(t, prov.Init(context.Background()))
}

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		opts *dynamosegment.Options
		name string
		nilC bool
	}{
		{name: "nil client", nilC: true, opts: &dynamosegment.Options{Table: testTable}},
		{name: "no table", opts: &dynamosegment.Options{}},
		{name: "bad layout", opts: &dynamosegment.Options{
			Table: testTable, Segments: map[string]dynamosegment.SegmentOptions{"a": {Layout: "tree"}},
		}},
		{name: "bad name", opts: &dynamosegment.Options{
			Table: testTable, Segments: map[string]dynamosegment.SegmentOptions{"A#": {}},
		}},
		{name: "bad missing key", opts: &dynamosegment.Options{Table: testTable, MissingKey: "x"}},
		{name: "bad missing key of a segment", opts: &dynamosegment.Options{
			Table: testTable, Segments: map[string]dynamosegment.SegmentOptions{"a": {MissingKey: "x"}},
		}},
		{name: "negative timeout", opts: &dynamosegment.Options{Table: testTable, Timeout: -1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var client dynamosegment.Client
			if !tt.nilC {
				client = newFake()
			}

			prov, err := dynamosegment.New(client, tt.opts)
			require.ErrorIs(t, err, dynamosegment.ErrInvalidOptions)
			assert.Nil(t, prov)
		})
	}

	prov, err := dynamosegment.New(newFake(), nil)
	require.ErrorIs(t, err, dynamosegment.ErrInvalidOptions)
	assert.Nil(t, prov)
}

func TestCapabilities(t *testing.T) {
	t.Parallel()

	caps := dynamosegment.Capabilities()

	assert.IsType(t, (*dynamosegment.Provider)(nil), caps.Provider)
	assert.IsType(t, (*dynamosegment.Provider)(nil), caps.Source)
	assert.IsType(t, (*dynamosegment.Provider)(nil), caps.Versioner)
	assert.IsType(t, (*dynamosegment.Provider)(nil), caps.Sizer)
	assert.IsType(t, (*dynamosegment.Provider)(nil), caps.Meta)
	assert.True(t, caps.RefusesKey)
	require.NoError(t, segment.RequireMode("a", segment.ModeLookup, "dynamodb", &caps))
	require.NoError(t, segment.RequireMode("a", segment.ModeSnapshot, "dynamodb", &caps))
}
