package dynamosegment_test

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func collect(t *testing.T, prov *dynamosegment.Provider, name string) ([]string, error) {
	t.Helper()

	var (
		ids []string
		err error
	)

	for id, memberErr := range prov.Members(context.Background(), name) {
		if memberErr != nil {
			err = memberErr

			break
		}

		ids = append(ids, id)
	}

	return ids, err
}

func TestProvider_Members(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		setup   func(f *fakeClient)
		name    string
		segment string
		layout  dynamosegment.Layout
		wantIDs []string
		wantCls dynamosegment.Class
	}{
		{
			name: "the set item of the current generation", segment: "gamma", layout: dynamosegment.LayoutSet,
			setup: func(f *fakeClient) {
				f.meta("gamma", attrs{"gen": num(2)})
				f.set("gamma", 2, "a", "b", "c")
				f.set("gamma", 1, "old")
			},
			wantIDs: []string{"a", "b", "c"},
		},
		{
			name: "a hand made segment in generation 0", segment: "gamma", layout: dynamosegment.LayoutSet,
			setup:   func(f *fakeClient) { f.set("gamma", 0, "x") },
			wantIDs: []string{"x"},
		},
		{
			name: "a managed segment with no member yields nothing", segment: "gamma", layout: dynamosegment.LayoutSet,
			setup: func(f *fakeClient) { f.meta("gamma", attrs{"members": num(0)}) },
		},
		{
			name: "no metadata and no shard is missing", segment: "gamma", layout: dynamosegment.LayoutSet,
			setup: func(*fakeClient) {}, wantErr: segment.ErrSegmentMissing,
		},
		{
			name: "the keys layout: the member items, paged", segment: "gamma", layout: dynamosegment.LayoutKeys,
			setup: func(f *fakeClient) {
				f.pageSize = 2
				f.meta("gamma", attrs{"gen": num(1)})
				f.member("gamma", 1, "a")
				f.member("gamma", 1, "b#c")
				f.member("gamma", 1, "d")
				f.member("gamma", 0, "old")
			},
			wantIDs: []string{"a", "b#c", "d"},
		},
		{
			name: "a segment that is not configured", segment: "nope", layout: dynamosegment.LayoutSet,
			setup: func(*fakeClient) {}, wantErr: segment.ErrSegmentMissing,
		},
		{
			name: "a failed query fails the pull", segment: "gamma", layout: dynamosegment.LayoutSet,
			setup: func(f *fakeClient) {
				f.failQueryAt = 1
				f.set("gamma", 0, "a")
			},
			wantErr: dynamosegment.ErrUnavailable,
		},
		{
			name: "a failed metadata read fails the pull", segment: "gamma", layout: dynamosegment.LayoutSet,
			setup:   func(f *fakeClient) { f.failBatch = &smithy.GenericAPIError{Code: "AccessDeniedException"} },
			wantErr: dynamosegment.ErrServer,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			tt.setup(fake)

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments: map[string]dynamosegment.SegmentOptions{"gamma": {Layout: tt.layout}},
			})

			ids, err := collect(t, prov, tt.segment)

			assert.ElementsMatch(t, tt.wantIDs, ids)

			if tt.wantErr == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

func TestProvider_Members_Stops(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.set("gamma", 0, "a", "b", "c")

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"gamma": {Layout: dynamosegment.LayoutSet}},
	})

	count := 0

	for range prov.Members(context.Background(), "gamma") {
		count++

		break
	}

	assert.Equal(t, 1, count)

	require.NoError(t, prov.Shutdown(context.Background()))

	_, err := collect(t, prov, "gamma")
	assert.ErrorIs(t, err, dynamosegment.ErrClosed)
}

func TestProvider_Size(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		setup     func(f *fakeClient)
		name      string
		layout    dynamosegment.Layout
		holdLimit int
		want      int
	}{
		{
			name: "the count of the writer", layout: dynamosegment.LayoutSet,
			setup: func(f *fakeClient) { f.meta("gamma", attrs{"members": num(42)}) }, want: 42,
		},
		{
			name: "counted from the set item", layout: dynamosegment.LayoutSet,
			setup: func(f *fakeClient) { f.set("gamma", 0, "a", "b", "c") }, want: 3,
		},
		{name: "missing is zero", layout: dynamosegment.LayoutSet, setup: func(*fakeClient) {}},
		{
			name: "keys: the count of the writer", layout: dynamosegment.LayoutKeys,
			setup: func(f *fakeClient) { f.meta("gamma", attrs{"members": num(7)}) }, want: 7,
		},
		{
			name: "keys: counted with a Query, paged", layout: dynamosegment.LayoutKeys,
			setup: func(f *fakeClient) {
				f.pageSize = 2
				f.member("gamma", 0, "a")
				f.member("gamma", 0, "b")
				f.member("gamma", 0, "c")
			},
			want: 3,
		},
		{
			name: "keys: the count stops past the hold limit", layout: dynamosegment.LayoutKeys, holdLimit: 2,
			setup: func(f *fakeClient) {
				f.pageSize = 2
				for _, id := range []string{"a", "b", "c", "d", "e", "f"} {
					f.member("gamma", 0, id)
				}
			},
			want: 4, // the pages of the Query hold the count past the limit, which is all that "too large" needs
		},
		{name: "keys: missing is zero", layout: dynamosegment.LayoutKeys, setup: func(*fakeClient) {}},
		{
			name: "a failure", layout: dynamosegment.LayoutSet,
			setup:   func(f *fakeClient) { f.failBatch = errBoom },
			wantErr: dynamosegment.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			tt.setup(fake)

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments: map[string]dynamosegment.SegmentOptions{
					"gamma": {Layout: tt.layout, HoldLimit: tt.holdLimit},
				},
			})

			got, err := prov.Size(context.Background(), "gamma")

			assert.Equal(t, tt.want, got)

			if tt.wantErr == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

func TestProvider_Version(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		setup     func(f *fakeClient)
		name      string
		want      string
		opts      dynamosegment.SegmentOptions
		refresh   bool
		wantStale bool
	}{
		{
			name: "explicit version item, string", opts: dynamosegment.SegmentOptions{VersionKey: "ver-a"},
			setup: func(f *fakeClient) {
				f.put("ver-a", "meta", attrs{"version": &types.AttributeValueMemberS{Value: "r7"}})
			},
			want: "v:r7",
		},
		{
			name: "explicit version item, number", opts: dynamosegment.SegmentOptions{VersionKey: "ver-a"},
			setup: func(f *fakeClient) { f.put("ver-a", "meta", attrs{"version": num(9)}) },
			want:  "v:9",
		},
		{
			name: "explicit version item missing", opts: dynamosegment.SegmentOptions{VersionKey: "ver-a"},
			setup: func(*fakeClient) {}, want: segment.AbsentVersion,
		},
		{
			name: "explicit version wins over the metadata",
			opts: dynamosegment.SegmentOptions{VersionKey: "ver-a", MetaVersion: true},
			setup: func(f *fakeClient) {
				f.meta("v", attrs{"version": num(3)})
				f.put("ver-a", "meta", attrs{"version": num(9)})
			},
			want: "v:9",
		},
		{
			name: "explicit version, the call fails", opts: dynamosegment.SegmentOptions{VersionKey: "ver-a"},
			setup: func(f *fakeClient) { f.failBatch = errBoom }, wantErr: dynamosegment.ErrUnavailable,
		},
		{
			name: "the metadata token", opts: dynamosegment.SegmentOptions{MetaVersion: true}, refresh: true,
			setup: func(f *fakeClient) {
				f.meta("v", attrs{"version": num(3), "updatedAt": num(1_796_119_200_000)})
			},
			want: "m:3:2026-12-01T10:00:00Z",
		},
		{
			name: "a metadata item that no writer announced has no version",
			opts: dynamosegment.SegmentOptions{MetaVersion: true}, refresh: true,
			setup: func(f *fakeClient) { f.meta("v", nil) }, wantErr: segment.ErrNoVersion,
		},
		{
			name: "no metadata item has no version", opts: dynamosegment.SegmentOptions{MetaVersion: true},
			refresh: true, setup: func(*fakeClient) {}, wantErr: segment.ErrNoVersion,
		},
		{
			name: "nothing to follow", opts: dynamosegment.SegmentOptions{}, setup: func(*fakeClient) {},
			wantErr: segment.ErrNoVersion,
		},
		{
			name: "a failed metadata read is the version", opts: dynamosegment.SegmentOptions{MetaVersion: true},
			refresh: true, setup: func(f *fakeClient) { f.failBatch = errBoom }, wantErr: dynamosegment.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			tt.setup(fake)

			prov, _ := newProvider(
				t,
				fake,
				&dynamosegment.Options{Segments: map[string]dynamosegment.SegmentOptions{"v": tt.opts}},
			)

			if tt.refresh {
				_ = prov.RefreshMeta(context.Background())
			}

			got, err := prov.Version(context.Background(), "v")

			assert.Equal(t, tt.want, got)

			if tt.wantErr == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.wantErr)
			}
		})
	}

	prov, _ := newProvider(t, newFake(), &dynamosegment.Options{})
	_, err := prov.Version(context.Background(), "nope")
	assert.ErrorIs(t, err, segment.ErrSegmentMissing)
}

func TestProvider_MetaOf_Stale(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.meta("v", attrs{"version": num(3), "members": num(5), "pending": &types.AttributeValueMemberS{Value: "c1"}})

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"v": {MetaVersion: true}},
	})
	require.NoError(t, prov.RefreshMeta(context.Background()))

	meta, ok := prov.MetaOf("v")
	require.True(t, ok)
	assert.Equal(t, segment.SDKMeta{Version: 3, Members: 5, HasMembers: true, Pending: true}, meta)

	fake.failBatch = errBoom

	require.Error(t, prov.RefreshMeta(context.Background()))

	meta, ok = prov.MetaOf("v")
	require.True(t, ok)
	assert.True(t, meta.Stale)
	assert.Equal(t, int64(3), meta.Version)

	_, ok = prov.MetaOf("other")
	assert.False(t, ok)
}

// TestProvider_Contains_SeesTheNewGeneration drives the clock: a call that finds the held metadata older than the
// interval reads it with the same BatchGetItem and answers from the old generation for that one call.
func TestProvider_Contains_SeesTheNewGeneration(t *testing.T) {
	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		fake := newFake()
		fake.meta("beta", attrs{"gen": num(1)})
		fake.member("beta", 1, "a")
		fake.member("beta", 2, "b")

		prov, _ := newProvider(t, fake, &dynamosegment.Options{
			MetaInterval: time.Minute, Segments: map[string]dynamosegment.SegmentOptions{"beta": {}},
		})
		require.NoError(t, prov.Init(context.Background()))

		ask := func() []segment.State {
			lookups := []segment.Lookup{{Segment: "beta", ID: "a"}, {Segment: "beta", ID: "b"}}
			require.NoError(t, prov.Contains(context.Background(), lookups))

			return states(lookups)
		}

		assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, ask())

		// the writer switches the generation
		fake.meta("beta", attrs{"gen": num(2)})

		// inside the interval the relay still answers from the generation it holds
		control.StepElapsed(time.Second)
		assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, ask())

		// past it the call reads the metadata in its own request, and the next call reads the new generation
		fake.batches = nil

		control.StepElapsed(time.Minute)
		assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, ask())
		assert.Equal(t, []int{3}, fake.batches) // two lookups and the metadata item: ONE request

		fake.batches = nil

		assert.Equal(t, []segment.State{segment.NotMember, segment.Member}, ask())
		assert.Equal(t, []int{2}, fake.batches)
	})
}
