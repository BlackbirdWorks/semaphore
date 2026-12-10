package valkeystore_test

import (
	"context"
	"iter"
	"slices"
	"time"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func clientOf(t *testing.T, addr string) valkey.Client {
	t.Helper()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{addr}, DisableCache: true, ForceSingleClient: true,
	})
	require.NoError(t, err)

	t.Cleanup(client.Close)

	return client
}

func TestStore_contract(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	segmentstest.RunContract(t, func(t *testing.T) store.Store {
		t.Helper()

		st, err := valkeystore.New(clientOf(t, srv.Addr()))
		require.NoError(t, err)

		return st
	})
}

func TestNew(t *testing.T) {
	t.Parallel()

	st, err := valkeystore.New(nil)
	require.ErrorIs(t, err, valkeystore.ErrNilClient)
	assert.Nil(t, st)
}

func TestStore_stopped(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	st, err := valkeystore.New(clientOf(t, srv.Addr()))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	nothing := func([]string) error { return nil }
	change := &store.Change{Token: "t", Batches: [][]string{{"a"}}}

	for _, layout := range []store.Layout{store.LayoutSet, store.LayoutKeys} {
		ref := &store.Ref{Name: "n", Key: "k:{n}", Layout: layout}

		_, err = st.Lock(ctx, ref, "t", time.Minute)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, st.Unlock(ctx, ref, "t"), context.Canceled)
		require.ErrorIs(t, st.Scan(ctx, ref, nothing), context.Canceled)

		_, err = st.Contains(ctx, ref, []string{"a"})
		require.ErrorIs(t, err, context.Canceled)

		_, _, err = st.Apply(ctx, ref, change)
		require.ErrorIs(t, err, context.Canceled)

		change.Remove = true
		_, _, err = st.Apply(ctx, ref, change)
		require.ErrorIs(t, err, context.Canceled)

		change.Remove = false

		_, _, err = st.Count(ctx, ref, 1)
		require.ErrorIs(t, err, context.Canceled)
	}

	set := &store.Ref{Name: "n", Key: "k:{n}", Layout: store.LayoutSet}
	rep := &store.Replacement{IDs: iter.Seq[string](slices.Values([]string{"a"})), Token: "t"}

	require.ErrorIs(t, st.Replace(ctx, set, rep), context.Canceled)
	require.ErrorIs(t, st.Announce(ctx, "v", "x"), context.Canceled)

	_, _, err = st.Value(ctx, "v")
	require.ErrorIs(t, err, context.Canceled)

	_, err = st.WriteMeta(ctx, "m", &store.MetaWrite{})
	require.ErrorIs(t, err, context.Canceled)

	_, _, err = st.Meta(ctx, "m")
	require.ErrorIs(t, err, context.Canceled)
}

func TestStore_Replace_keys(t *testing.T) {
	t.Parallel()

	st, err := valkeystore.New(clientOf(t, admintest.StartStub(t, false).Addr()))
	require.NoError(t, err)

	err = st.Replace(t.Context(), &store.Ref{Name: "n", Key: "k:", Layout: store.LayoutKeys}, &store.Replacement{})
	require.ErrorIs(t, err, valkeystore.ErrUnsupported)
}
