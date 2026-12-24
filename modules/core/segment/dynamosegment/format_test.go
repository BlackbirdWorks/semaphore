package dynamosegment_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

func TestProvider_MetadataFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		formatVal       types.AttributeValue
		name            string
		wantLabel       string
		wantUnsupported bool
		wantState       segment.State
	}{
		{name: "missing format is 1", wantLabel: "1", wantState: segment.Member},
		{
			name: "number 1 works normally", formatVal: num(1),
			wantLabel: "1", wantState: segment.Member,
		},
		{
			name: "number 2 is unsupported", formatVal: num(2),
			wantUnsupported: true, wantLabel: "2", wantState: segment.Unknown,
		},
		{
			name: "string 1 is unsupported invalid", formatVal: &types.AttributeValueMemberS{Value: "1"},
			wantUnsupported: true, wantLabel: "invalid", wantState: segment.Unknown,
		},
		{
			name: "bool true is unsupported invalid", formatVal: &types.AttributeValueMemberBOOL{Value: true},
			wantUnsupported: true, wantLabel: "invalid", wantState: segment.Unknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.set(segVIP, memAlice)

			item := attrs{
				dynamoproto.AttrPK:        &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(segVIP)},
				dynamoproto.AttrSK:        &types.AttributeValueMemberS{Value: dynamoproto.SKMeta},
				dynamoproto.AttrVersion:   num(3),
				dynamoproto.AttrUpdatedAt: num(1_700_000_000_000),
				dynamoproto.AttrLayout:    &types.AttributeValueMemberS{Value: "set"},
				dynamoproto.AttrMode:      &types.AttributeValueMemberS{Value: "snapshot"},
			}
			if tt.formatVal != nil {
				item[dynamoproto.AttrFormat] = tt.formatVal
			}

			fake.table[[2]string{dynamoproto.MetaPK(segVIP), dynamoproto.SKMeta}] = item

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments: map[string]dynamosegment.SegmentOptions{
					segVIP: {Layout: segment.LayoutSet, MetaVersion: true},
				},
			})

			require.NoError(t, prov.RefreshMeta(t.Context()))

			meta, found := prov.MetaOf(segVIP)
			require.True(t, found)
			assert.Equal(t, tt.wantUnsupported, meta.FormatUnsupported)
			assert.Equal(t, tt.wantLabel, meta.FormatLabel())

			before := fake.calls()
			lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
			require.NoError(t, prov.Contains(t.Context(), lookups))
			assert.Equal(t, tt.wantState, lookups[0].State)

			if tt.wantUnsupported {
				assert.Equal(t, before, fake.calls(), "no lookup call when format is unsupported")

				_, err := prov.Version(t.Context(), segVIP)
				require.ErrorIs(t, err, dynamosegment.ErrUnsupportedFormat)

				var memErr error
				for _, err = range prov.Members(t.Context(), segVIP) {
					memErr = err
				}

				require.ErrorIs(t, memErr, dynamosegment.ErrUnsupportedFormat)

				_, err = prov.Size(t.Context(), segVIP)
				require.ErrorIs(t, err, dynamosegment.ErrUnsupportedFormat)

				// Recovery back to format 1 restores normal answers.
				item[dynamoproto.AttrFormat] = num(1)

				require.NoError(t, prov.RefreshMeta(t.Context()))

				recovered := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
				require.NoError(t, prov.Contains(t.Context(), recovered))
				assert.Equal(t, segment.Member, recovered[0].State)

				return
			}

			assert.Greater(t, fake.calls(), before)
			ver, err := prov.Version(t.Context(), segVIP)
			require.NoError(t, err)
			assert.NotEmpty(t, ver)
		})
	}
}

func TestProvider_ExplicitVersionKey_DoesNotOpenDAXWindowOnMetaChange(t *testing.T) {
	t.Parallel()

	const versionKeyVIP = "ver#vip"

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()
	plain.stamp = clk.Now
	plain.set(segVIP, memAlice)
	plain.table[[2]string{versionKeyVIP, dynamoproto.SKMeta}] = attrs{
		dynamoproto.AttrPK:      &types.AttributeValueMemberS{Value: versionKeyVIP},
		dynamoproto.AttrSK:      &types.AttributeValueMemberS{Value: dynamoproto.SKMeta},
		dynamoproto.AttrVersion: &types.AttributeValueMemberS{Value: "declared-1"},
	}

	dax := newFakeDAX(plain, clk, daxTTL)

	prov, err := dynamosegment.New(plain, &dynamosegment.Options{
		Table: testTable, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
		Accelerated: dax, AcceleratedItemTTL: daxTTL, MetaInterval: daxInterval,
		Segments: map[string]dynamosegment.SegmentOptions{
			segVIP: {Layout: segment.LayoutSet, VersionKey: versionKeyVIP},
		},
	})
	require.NoError(t, err)

	plain.table[[2]string{dynamoproto.MetaPK(segVIP), dynamoproto.SKMeta}] = attrs{
		dynamoproto.AttrPK:        &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(segVIP)},
		dynamoproto.AttrSK:        &types.AttributeValueMemberS{Value: dynamoproto.SKMeta},
		dynamoproto.AttrVersion:   num(1),
		dynamoproto.AttrUpdatedAt: num(1_700_000_000_000),
		dynamoproto.AttrFormat:    num(1),
	}

	require.NoError(t, prov.RefreshMeta(t.Context()))

	// Version comes from explicit VersionKey; let its initial consistent window expire first.
	ver, err := prov.Version(t.Context(), segVIP)
	require.NoError(t, err)
	assert.Equal(t, "v:declared-1", ver)
	clk.advance(daxWindow())

	// Changing the segment metadata must not open a DAX consistent window for an explicit VersionKey segment.
	plain.table[[2]string{dynamoproto.MetaPK(segVIP), dynamoproto.SKMeta}][dynamoproto.AttrVersion] = num(2)

	require.NoError(t, prov.RefreshMeta(t.Context()))

	beforePlain, beforeDAX := plain.calls(), len(dax.asked())
	lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
	require.NoError(t, prov.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, beforePlain, plain.calls(), "explicit VersionKey metadata change must not bypass DAX")
	assert.Greater(t, len(dax.asked()), beforeDAX)

	// Unsupported format still blocks lookups even with an explicit VersionKey.
	plain.table[[2]string{dynamoproto.MetaPK(segVIP), dynamoproto.SKMeta}][dynamoproto.AttrFormat] = num(2)

	require.NoError(t, prov.RefreshMeta(t.Context()))

	blocked := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
	require.NoError(t, prov.Contains(t.Context(), blocked))
	assert.Equal(t, segment.Unknown, blocked[0].State)
}

func TestProvider_RefreshMeta_NoSegments(t *testing.T) {
	t.Parallel()

	prov, _ := newProvider(t, newFake(), &dynamosegment.Options{})
	require.NoError(t, prov.RefreshMeta(t.Context()))
}
