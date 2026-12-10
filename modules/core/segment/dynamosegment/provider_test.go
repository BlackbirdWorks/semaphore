package dynamosegment_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

func newProvider(
	t *testing.T,
	fake *fakeClient,
	opts *dynamosegment.Options,
) (*dynamosegment.Provider, *dynamosegment.Counters) {
	t.Helper()

	counters := &dynamosegment.Counters{}
	opts.Table, opts.Observer = testTable, counters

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

func TestProvider_Contains(t *testing.T) {
	t.Parallel()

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
			name: "keys layout: member and not a member, one call",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"beta": {}}},
			setup: func(f *fakeClient) {
				f.member("beta", 0, "alice")
			},
			lookups:   []segment.Lookup{{Segment: "beta", ID: "alice"}, {Segment: "beta", ID: "bob"}},
			want:      []segment.State{segment.Member, segment.NotMember},
			wantTrips: 2, // the metadata of a segment that was never read is read first
		},
		{
			name: "set layout reads the one item of the segment",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{
				"gamma": {Layout: dynamosegment.LayoutSet},
			}},
			setup: func(f *fakeClient) {
				f.meta("gamma", attrs{"gen": num(2)})
				f.set("gamma", 2, "alice", "carol")
				f.set("gamma", 0, "old")
			},
			lookups: []segment.Lookup{
				{Segment: "gamma", ID: "carol"}, {Segment: "gamma", ID: "bob"}, {Segment: "gamma", ID: "old"},
			},
			want:      []segment.State{segment.Member, segment.NotMember, segment.NotMember},
			wantTrips: 2, // the metadata of a segment that was never read is read first
		},
		{
			name: "a keys and a set segment in one evaluation",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{
				"keys": {}, "sets": {Layout: dynamosegment.LayoutSet},
			}},
			setup: func(f *fakeClient) {
				f.meta("keys", nil)
				f.meta("sets", nil)
				f.member("keys", 0, "a")
				f.set("sets", 0, "b")
			},
			lookups: []segment.Lookup{
				{Segment: "keys", ID: "a"}, {Segment: "sets", ID: "b"}, {Segment: "sets", ID: "a"},
			},
			want:      []segment.State{segment.Member, segment.Member, segment.NotMember},
			wantTrips: 2,
		},
		{
			name:      "id with a hash in it",
			opts:      dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"beta": {}}},
			setup:     func(f *fakeClient) { f.member("beta", 0, "a#b#g1") },
			lookups:   []segment.Lookup{{Segment: "beta", ID: "a#b#g1"}, {Segment: "beta", ID: "a"}},
			want:      []segment.State{segment.Member, segment.NotMember},
			wantTrips: 2,
		},
		{
			name:    "empty and broken ids are not members and cost no request",
			opts:    dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"beta": {}}},
			setup:   func(*fakeClient) {},
			lookups: []segment.Lookup{{Segment: "beta", ID: ""}, {Segment: "beta", ID: "\xff"}},
			want:    []segment.State{segment.NotMember, segment.NotMember},
		},
		{
			name: "an id over the limit is unknown",
			opts: dynamosegment.Options{
				MaxIDBytes: 4,
				Segments:   map[string]dynamosegment.SegmentOptions{"beta": {}},
			},
			setup:   func(*fakeClient) {},
			lookups: []segment.Lookup{{Segment: "beta", ID: "abcde"}},
			want:    []segment.State{segment.Unknown},
		},
		{
			name:    "a segment that is not configured is unknown",
			opts:    dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"beta": {}}},
			setup:   func(*fakeClient) {},
			lookups: []segment.Lookup{{Segment: "other", ID: "a"}},
			want:    []segment.State{segment.Unknown},
		},
		{
			name: "missingKey unknown: no metadata item and no member",
			opts: dynamosegment.Options{
				MissingKey: dynamosegment.MissingUnknown,
				Segments:   map[string]dynamosegment.SegmentOptions{"hand": {}, "managed": {}},
			},
			setup: func(f *fakeClient) {
				f.meta("managed", nil)
				f.member("hand", 0, "a")
			},
			lookups: []segment.Lookup{
				{Segment: "hand", ID: "a"}, {Segment: "hand", ID: "b"}, {Segment: "managed", ID: "b"},
			},
			want:      []segment.State{segment.Member, segment.Unknown, segment.NotMember},
			wantTrips: 2,
		},
		{
			name: "a failed call leaves every lookup unknown",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"beta": {}}},
			setup: func(f *fakeClient) {
				f.failBatch = &smithy.GenericAPIError{Code: "AccessDeniedException"}
			},
			lookups:    []segment.Lookup{{Segment: "beta", ID: "a"}},
			want:       []segment.State{segment.Unknown},
			wantTrips:  1,
			wantErrCls: dynamosegment.ClassServer,
		},
		{
			name: "a throttle is unavailable",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"beta": {}}},
			setup: func(f *fakeClient) {
				f.failBatch = &smithy.GenericAPIError{Code: "ThrottlingException"}
			},
			lookups:    []segment.Lookup{{Segment: "beta", ID: "a"}},
			want:       []segment.State{segment.Unknown},
			wantTrips:  1,
			wantErrCls: dynamosegment.ClassUnavailable,
		},
		{
			name: "a transport error is unavailable",
			opts: dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"beta": {}}},
			setup: func(f *fakeClient) {
				f.failBatch = errBoom
			},
			lookups:    []segment.Lookup{{Segment: "beta", ID: "a"}},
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
				assert.NoError(t, err)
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
// segments of both layouts, once the generations are known.
func TestProvider_Contains_RoundTrips(t *testing.T) {
	t.Parallel()

	for _, count := range []int{1, 3, 10} {
		t.Run(strconv.Itoa(count)+" segments", func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			segs := map[string]dynamosegment.SegmentOptions{}

			var lookups []segment.Lookup

			for i := range count {
				name := "seg" + strconv.Itoa(i)
				lookups = append(
					lookups,
					segment.Lookup{Segment: name, ID: "u1"},
					segment.Lookup{Segment: name, ID: "u2"},
				)

				if i%2 == 0 {
					segs[name] = dynamosegment.SegmentOptions{}
					fake.member(name, 0, "u1")
				} else {
					segs[name] = dynamosegment.SegmentOptions{Layout: dynamosegment.LayoutSet}
					fake.set(name, 0, "u1")
				}
			}

			prov, counters := newProvider(t, fake, &dynamosegment.Options{Segments: segs})
			require.NoError(t, prov.Init(context.Background()))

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
			assert.Len(t, fake.batches, 1+2) // the Init read and the two evaluations
		})
	}
}

func TestProvider_Contains_Chunks(t *testing.T) {
	t.Parallel()

	fake := newFake()

	var lookups []segment.Lookup

	for i := range 250 {
		id := "u" + strconv.Itoa(i)
		lookups = append(lookups, segment.Lookup{Segment: "beta", ID: id}, segment.Lookup{Segment: "beta", ID: id})

		if i%2 == 0 {
			fake.member("beta", 0, id)
		}
	}

	prov, counters := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"beta": {}},
	})
	require.NoError(t, prov.Init(context.Background()))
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
			fake.member("beta", 0, "a")
			fake.member("beta", 0, "b")

			prov, counters := newProvider(t, fake, &dynamosegment.Options{
				Segments: map[string]dynamosegment.SegmentOptions{"beta": {}},
			})
			require.NoError(t, prov.Init(context.Background()))
			// the Init read is the first call of the fake: the leave list counts from the evaluation
			fake.batches, fake.leave = nil, tt.leave

			lookups := []segment.Lookup{{Segment: "beta", ID: "a"}, {Segment: "beta", ID: "b"}}
			err := prov.Contains(context.Background(), lookups)

			assert.Equal(t, tt.want, states(lookups))
			assert.Equal(t, tt.wantTrips, counters.Snapshot().RoundTrips)

			if tt.wantErrCls != dynamosegment.ClassNone {
				var lookupErr *dynamosegment.LookupError

				require.ErrorAs(t, err, &lookupErr)
				assert.Equal(t, tt.wantErrCls, lookupErr.Class)
				assert.ErrorIs(t, err, dynamosegment.ErrUnavailable)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestProvider_Contains_Closed(t *testing.T) {
	t.Parallel()

	prov, _ := newProvider(t, newFake(), &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"beta": {}},
	})
	require.NoError(t, prov.Shutdown(context.Background()))
	require.NoError(t, prov.Shutdown(context.Background()))

	lookups := []segment.Lookup{{Segment: "beta", ID: "a", State: segment.Member}}

	assert.ErrorIs(t, prov.Contains(context.Background(), lookups), dynamosegment.ErrClosed)
	assert.Equal(t, segment.Unknown, lookups[0].State)
	assert.ErrorIs(t, prov.Init(context.Background()), dynamosegment.ErrClosed)
	assert.ErrorIs(t, prov.RefreshMeta(context.Background()), dynamosegment.ErrClosed)
	assert.True(t, prov.Status().Closed)
	assert.True(t, prov.Health().Closed)
}

func TestProvider_Contains_Canceled(t *testing.T) {
	t.Parallel()

	fake := newFake()
	prov, counters := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"beta": {}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	lookups := []segment.Lookup{{Segment: "beta", ID: "a"}}
	err := prov.Contains(ctx, lookups)

	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	assert.Empty(t, fake.batches)
	assert.Equal(t, uint64(1), counters.Snapshot().Canceled)
	assert.NoError(t, prov.Contains(context.Background(), nil))
}

func TestProvider_Contains_Metadata(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.meta("beta", attrs{"gen": num(3), "version": num(7)})
	fake.member("beta", 3, "new")
	fake.member("beta", 0, "old")

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"beta": {}},
	})

	lookups := []segment.Lookup{{Segment: "beta", ID: "new"}, {Segment: "beta", ID: "old"}}
	require.NoError(t, prov.Contains(context.Background(), lookups))

	// the first evaluation reads the metadata (the generation) and then the members: two calls, then none for metadata
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, states(lookups))
	assert.Equal(t, []int{1, 2}, fake.batches)

	meta, ok := prov.MetaOf("beta")
	require.True(t, ok)
	assert.Equal(t, int64(3), meta.Generation)
	assert.Equal(t, int64(7), meta.Version)
}

func TestProvider_Contains_BadItem(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.meta("bad", attrs{"gen": &types.AttributeValueMemberS{Value: "x"}})
	fake.meta("good", attrs{"version": num(2)})
	fake.member("good", 0, "a")

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"bad": {}, "good": {}},
	})

	err := prov.RefreshMeta(context.Background())
	require.ErrorIs(t, err, dynamosegment.ErrBadMeta)
	assert.NotContains(t, err.Error(), "x")

	_, badFound := prov.MetaOf("bad")
	_, goodFound := prov.MetaOf("good")

	assert.False(t, badFound)
	assert.True(t, goodFound)

	// the bad one is read as absent, reported once
	require.NoError(t, prov.RefreshMeta(context.Background()))

	lookups := []segment.Lookup{{Segment: "good", ID: "a"}}
	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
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

	assert.NotEqual(t, caps.Provider, nil)
	assert.NotEqual(t, caps.Source, nil)
	assert.NotEqual(t, caps.Versioner, nil)
	assert.NotEqual(t, caps.Sizer, nil)
	assert.NotEqual(t, caps.Meta, nil)
	assert.True(t, caps.RefusesKey)
	assert.True(t, caps.HoldsKeys)
	assert.NoError(t, segment.RequireMode("a", segment.ModeLookup, "dynamodb", &caps))
}
