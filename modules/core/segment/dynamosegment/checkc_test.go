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

// The first token that a provider sees opens the consistent window: a provider that starts with a failed read, or that
// is rebuilt on a reload, may sit under answers that were cached under no version.
func TestProvider_ConsistentWindow_FirstToken(t *testing.T) {
	t.Parallel()

	const interval = 10 * time.Second

	tests := []struct {
		name          string
		failFirstRead bool
	}{
		{name: "a fresh provider"},
		{name: "the first good read after a failed one", failFirstRead: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
			fake := newFake()
			fake.member(segVIP, memAlice)
			fake.setMetaVersion(segVIP, 7)

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments:     map[string]dynamosegment.SegmentOptions{segVIP: {MetaVersion: true}},
				MetaInterval: interval, Now: clk.Now,
			})

			if tt.failFirstRead {
				fake.Fail()
				require.Error(t, prov.RefreshMeta(t.Context()))
				fake.Heal()
			}

			require.NoError(t, prov.RefreshMeta(t.Context()))

			lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
			require.NoError(t, prov.Contains(t.Context(), lookups))
			assert.True(t, fake.lastConsistent(), "inside the window of the first token")

			clk.advance(interval + time.Second)
			require.NoError(t, prov.Contains(t.Context(), lookups))
			assert.False(t, fake.lastConsistent(), "after one interval")
		})
	}
}

// Init does the one check call, and the first lookup after it makes no call besides its own.
func TestProvider_Init_FirstLookupMakesNoExtraCall(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.member(segVIP, memAlice)

	prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segVIP)})

	require.NoError(t, prov.Init(t.Context()))
	assert.Equal(t, 1, fake.calls(), "Init is one call")

	lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
	require.NoError(t, prov.Contains(t.Context(), lookups))
	assert.Equal(t, 2, fake.calls(), "the lookup is one call")
	assert.Equal(t, []segment.State{segment.Member}, states(lookups))
}

// An informational attribute of a metadata item with a type that cannot be text is ignored: the version still counts,
// and the segment is reported once.
func TestProvider_RefreshMeta_InformationalAttributesOfTheWrongType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		pending types.AttributeValue
		mode    types.AttributeValue
		name    string
	}{
		{name: "numbers", pending: num(1), mode: num(2)},
		{
			name:    "a bool and a list",
			pending: &types.AttributeValueMemberBOOL{Value: true},
			mode:    &types.AttributeValueMemberL{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.meta(segVIP, attrs{
				dynamoproto.AttrVersion: num(4), dynamoproto.AttrMode: tt.mode, dynamoproto.AttrPending: tt.pending,
			})

			prov, _ := newProvider(t, fake, &dynamosegment.Options{
				Segments: map[string]dynamosegment.SegmentOptions{segVIP: {MetaVersion: true}},
			})

			err := prov.RefreshMeta(t.Context())
			require.ErrorIs(t, err, dynamosegment.ErrBadMeta)

			meta, found := prov.MetaOf(segVIP)
			require.True(t, found, "the record is readable")
			assert.Equal(t, int64(4), meta.Version)
			assert.False(t, meta.Pending, "a pending mark of the wrong type is not pending")

			version, verr := prov.Version(t.Context(), segVIP)
			require.NoError(t, verr)
			assert.NotEmpty(t, version, "the version signal is kept")

			require.NoError(t, prov.RefreshMeta(t.Context()), "reported once while it lasts")

			fake.meta(segVIP, attrs{dynamoproto.AttrVersion: num(5)})
			require.NoError(t, prov.RefreshMeta(t.Context()), "a repaired record is quiet")
		})
	}
}
