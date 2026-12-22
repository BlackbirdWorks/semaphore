package dynamosegment_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

const attrMembers = "members"

func setSeg() map[string]dynamosegment.SegmentOptions {
	return map[string]dynamosegment.SegmentOptions{segGamma: {Layout: dynamosegment.LayoutSet}}
}

func collect(prov *dynamosegment.Provider, name string) ([]string, error) {
	var ids []string

	for id, err := range prov.Members(context.Background(), name) {
		if err != nil {
			return ids, err
		}

		ids = append(ids, id)
	}

	return ids, nil
}

func TestProvider_Members(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup   func(f *fakeClient)
		name    string
		opts    map[string]dynamosegment.SegmentOptions
		segment string
		wantErr error
		wantIDs []string
	}{
		{
			name: "the ids of the one item", segment: segGamma, opts: setSeg(),
			setup:   func(f *fakeClient) { f.set(segGamma, "a", "b", "c") },
			wantIDs: []string{"a", "b", "c"},
		},
		{
			name: "no item is missing", segment: segGamma, opts: setSeg(), setup: func(*fakeClient) {},
			wantErr: segment.ErrSegmentMissing,
		},
		{
			name: "the keys layout is not listed", segment: segBeta, opts: keysOnly(segBeta),
			setup: func(*fakeClient) {}, wantErr: dynamosegment.ErrSnapshotLayout,
		},
		{
			name: "a segment that is not configured", segment: "nope", opts: setSeg(),
			setup: func(*fakeClient) {}, wantErr: segment.ErrSegmentMissing,
		},
		{
			name: "a failed query fails the pull", segment: segGamma, opts: setSeg(),
			setup:   func(f *fakeClient) { f.failQueryAt = 1 },
			wantErr: dynamosegment.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			tt.setup(fake)

			prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: tt.opts})

			ids, err := collect(prov, tt.segment)

			assert.ElementsMatch(t, tt.wantIDs, ids)

			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestProvider_Members_Stops(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.set(segGamma, "a", "b", "c")

	prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: setSeg()})

	count := 0

	members := prov.Members(context.Background(), segGamma)
	members(func(string, error) bool {
		count++

		return false
	})

	assert.Equal(t, 1, count)

	require.NoError(t, prov.Shutdown(context.Background()))

	_, err := collect(prov, segGamma)
	require.ErrorIs(t, err, dynamosegment.ErrClosed)
}

func TestProvider_Size(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		setup   func(f *fakeClient)
		opts    map[string]dynamosegment.SegmentOptions
		name    string
		want    int
		refresh bool
	}{
		{
			name: "the count of the writer", refresh: true,
			opts: map[string]dynamosegment.SegmentOptions{
				segGamma: {Layout: dynamosegment.LayoutSet, MetaVersion: true},
			},
			setup: func(f *fakeClient) { f.meta(segGamma, attrs{attrMembers: num(42)}) }, want: 42,
		},
		{
			name: "counted from the ids of the item", opts: setSeg(),
			setup: func(f *fakeClient) { f.set(segGamma, "a", "b", "c") }, want: 3,
		},
		{name: "missing is zero", opts: setSeg(), setup: func(*fakeClient) {}},
		{
			name: "a keys segment is too large to hold, with no call", opts: keysOnly(segGamma),
			setup: func(f *fakeClient) { f.failBatch = errBoom }, want: int(^uint(0) >> 1),
		},
		{
			name: "a failure", opts: setSeg(),
			setup:   func(f *fakeClient) { f.failQueryAt = 1 },
			wantErr: dynamosegment.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			tt.setup(fake)

			prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: tt.opts})

			if tt.refresh {
				require.NoError(t, prov.RefreshMeta(context.Background()))
			}

			got, err := prov.Size(context.Background(), segGamma)

			assert.Equal(t, tt.want, got)

			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}

	prov, _ := newProvider(t, newFake(), &dynamosegment.Options{})
	_, err := prov.Size(context.Background(), "nope")
	require.ErrorIs(t, err, segment.ErrSegmentMissing)
}

func TestProvider_Version(t *testing.T) {
	t.Parallel()

	const verItem = "ver-a"

	tests := []struct {
		wantErr error
		setup   func(f *fakeClient)
		name    string
		want    string
		opts    dynamosegment.SegmentOptions
		refresh bool
	}{
		{
			name: "explicit version item, string", opts: dynamosegment.SegmentOptions{VersionKey: verItem},
			setup: func(f *fakeClient) {
				f.put(verItem, "meta", attrs{attrVer: &types.AttributeValueMemberS{Value: "r7"}})
			},
			want: "v:r7",
		},
		{
			name: "explicit version item, number", opts: dynamosegment.SegmentOptions{VersionKey: verItem},
			setup: func(f *fakeClient) { f.put(verItem, "meta", attrs{attrVer: num(9)}) },
			want:  "v:9",
		},
		{
			name: "explicit version item missing", opts: dynamosegment.SegmentOptions{VersionKey: verItem},
			setup: func(*fakeClient) {}, want: segment.AbsentVersion,
		},
		{
			name: "explicit version wins over the metadata",
			opts: dynamosegment.SegmentOptions{VersionKey: verItem, MetaVersion: true}, refresh: true,
			setup: func(f *fakeClient) {
				f.meta("v", attrs{attrVer: num(3)})
				f.put(verItem, "meta", attrs{attrVer: num(9)})
			},
			want: "v:9",
		},
		{
			name: "explicit version, the call fails", opts: dynamosegment.SegmentOptions{VersionKey: verItem},
			setup: func(f *fakeClient) { f.failBatch = errBoom }, wantErr: dynamosegment.ErrUnavailable,
		},
		{
			name: "the metadata token", opts: dynamosegment.SegmentOptions{MetaVersion: true}, refresh: true,
			setup: func(f *fakeClient) {
				f.meta("v", attrs{attrVer: num(3), "updatedAt": num(1_796_119_200_000)})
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

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments: map[string]dynamosegment.SegmentOptions{"v": tt.opts},
			})

			if tt.refresh {
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.RefreshMeta(context.Background())
			}

			got, err := prov.Version(context.Background(), "v")

			assert.Equal(t, tt.want, got)

			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}

	prov, _ := newProvider(t, newFake(), &dynamosegment.Options{})
	_, err := prov.Version(context.Background(), "nope")
	require.ErrorIs(t, err, segment.ErrSegmentMissing)
}

func TestProvider_MetaOf_Stale(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.meta("v", attrs{attrVer: num(3), attrMembers: num(5), "pending": &types.AttributeValueMemberS{Value: "c1"}})

	prov, _ := newProvider(t, fake, &dynamosegment.Options{
		Segments: map[string]dynamosegment.SegmentOptions{"v": {MetaVersion: true}},
	})
	require.NoError(t, prov.RefreshMeta(context.Background()))

	meta, ok := prov.MetaOf("v")
	require.True(t, ok)
	assert.Equal(t, segment.SDKMeta{Version: 3, Members: 5, HasMembers: true, Pending: true}, meta)

	fake.failBatch = &smithy.GenericAPIError{Code: "ThrottlingException"}

	require.Error(t, prov.RefreshMeta(context.Background()))

	meta, ok = prov.MetaOf("v")
	require.True(t, ok)
	assert.True(t, meta.Stale)
	assert.Equal(t, int64(3), meta.Version)

	_, ok = prov.MetaOf(segOther)
	assert.False(t, ok)
}
