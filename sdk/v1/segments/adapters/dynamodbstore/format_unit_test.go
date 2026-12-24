//go:build !docker

package dynamodbstore_test

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func TestStore_FormatGuardsAndVersionOnly(t *testing.T) {
	t.Parallel()

	badFormats := []struct {
		val  types.AttributeValue
		name string
	}{
		{name: "number 2", val: &types.AttributeValueMemberN{Value: "2"}},
		{name: "string 1", val: &types.AttributeValueMemberS{Value: "1"}},
		{name: "bool true", val: &types.AttributeValueMemberBOOL{Value: true}},
	}

	for _, tt := range badFormats {
		t.Run("refuses "+tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			lease := env.leased(t)

			item := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta)
			item[dynamoproto.AttrFormat] = tt.val
			item[dynamoproto.AttrVersion] = &types.AttributeValueMemberN{Value: "7"}
			env.fake.put(item)

			metaKey := redisproto.MetaKey("", segSet)

			_, err := env.store.SetPending(instantCtx(t), lease, metaKey, "p-1")
			require.ErrorIs(t, err, store.ErrUnsupportedFormat)

			_, err = env.store.WriteMeta(instantCtx(t), lease, metaKey, &store.MetaWrite{
				UpdatedAt: time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC),
				Layout:    store.LayoutSet, Mode: store.ModeSnapshot,
				Format: store.MetaFormat, Normalize: "trimLower", MaxIDBytes: 512, Writer: "v1.0.0",
			})
			require.ErrorIs(t, err, store.ErrUnsupportedFormat)

			got := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta)
			assert.Equal(t, tt.val, got[dynamoproto.AttrFormat])
			assert.Equal(t, &types.AttributeValueMemberN{Value: "7"}, got[dynamoproto.AttrVersion])
			assert.NotContains(t, got, dynamoproto.AttrPending)
		})
	}

	t.Run("VersionOnly leaves format and writer hints untouched", func(t *testing.T) {
		t.Parallel()

		env := newUnit(t)
		lease := env.leased(t)
		metaKey := redisproto.MetaKey("", segSet)

		_, err := env.store.WriteMeta(instantCtx(t), lease, metaKey, &store.MetaWrite{
			UpdatedAt: time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC),
			Layout:    store.LayoutSet, Mode: store.ModeSnapshot, Members: 3, HasMembers: true,
			Format: store.MetaFormat, Normalize: "trimLower", MaxIDBytes: 256, Writer: "v0.9.0",
		})
		require.NoError(t, err)

		ver, err := env.store.WriteMeta(instantCtx(t), lease, metaKey, &store.MetaWrite{
			UpdatedAt:   time.Date(2026, 12, 9, 14, 5, 0, 0, time.UTC),
			Layout:      store.LayoutKeys,
			Mode:        store.ModeLookup,
			VersionOnly: true,
			Format:      store.MetaFormat,
			Normalize:   "none",
			MaxIDBytes:  512,
			Writer:      "v1.0.0",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(2), ver)

		meta, found, err := env.store.Meta(instantCtx(t), metaKey)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, 1, meta.Format)
		assert.Equal(t, "trimLower", meta.Normalize)
		assert.Equal(t, 256, meta.MaxIDBytes)
		assert.True(t, meta.HasMaxIDBytes)
		assert.Equal(t, "v0.9.0", meta.Writer)
		assert.Equal(t, store.LayoutSet, meta.Layout)
		assert.Equal(t, store.ModeSnapshot, meta.Mode)
	})

	t.Run("Unlock does not delete metadata item carrying format", func(t *testing.T) {
		t.Parallel()

		env := newUnit(t)
		ref := &store.Ref{Name: segSet, Layout: store.LayoutSet, Key: segSet}

		held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
		require.NoError(t, err)
		require.True(t, held)

		item := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta)
		item[dynamoproto.AttrFormat] = &types.AttributeValueMemberN{Value: "2"}
		env.fake.put(item)

		require.NoError(t, env.store.Unlock(instantCtx(t), ref, ownerA))

		got := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta)
		require.NotNil(t, got, "item carrying format must not be deleted by Unlock")
		assert.Equal(t, &types.AttributeValueMemberN{Value: "2"}, got[dynamoproto.AttrFormat])
	})
}
