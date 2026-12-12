//go:build !docker

package dynamodbstore_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// padSet gives the set item of a segment an attribute that the size estimate of the adapter does not count, so that the
// estimate accepts a write that the service then cancels for the size of the item.
func padSet(env *unit, name string) {
	item := env.fake.get(dynamoproto.MetaPK(name), dynamoproto.SKSet)
	item["pad"] = str(strings.Repeat("x", itemLimit-itemBytes(item)-len("pad")-2)) // two bytes below the limit
	env.fake.put(item)
}

// TestStore_Apply_transactionCancelledForSize: a transaction that the service cancels for the size of the set item
// wrote nothing: the error is a refusal (ErrRefused and ErrSetTooLarge), so the writer drops its pending mark, raises
// no version and is not partial. When the lock condition failed in the same transaction, the lost lock wins.
func TestStore_Apply_transactionCancelledForSize(t *testing.T) {
	t.Parallel()

	t.Run("the writer refuses the call and drops its mark", func(t *testing.T) {
		t.Parallel()

		env := newUnit(t)
		writer := env.writer(t)

		_, err := writer.Add(instantCtx(t), segSet, []string{"keep"})
		require.NoError(t, err)

		before := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta)
		padSet(env, segSet)

		_, err = writer.Add(instantCtx(t), segSet, []string{"more"})
		require.ErrorIs(t, err, dynamoproto.ErrSetTooLarge)
		require.ErrorIs(t, err, store.ErrRefused)
		require.NotErrorIs(t, err, segments.ErrPartial)

		after := env.fake.get(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta)
		assert.Equal(t, [2]string{text(before[dynamoproto.AttrVersion]), ""},
			[2]string{text(after[dynamoproto.AttrVersion]), text(after[dynamoproto.AttrPending])},
			"the version did not move and no mark is left")
	})

	t.Run("a lost lock wins over the size", func(t *testing.T) {
		t.Parallel()

		env := newUnit(t)
		_, err := env.writer(t).Add(instantCtx(t), segSet, []string{"keep"})
		require.NoError(t, err)

		padSet(env, segSet)

		changed, held, err := env.store.Apply(instantCtx(t), refOf(segSet), &store.Change{
			Token: ownerA, TTL: time.Minute, Batches: [][]string{{"more"}},
		})
		require.NoError(t, err)
		assert.Equal(t, [2]any{int64(0), false}, [2]any{changed, held})
	})
}
