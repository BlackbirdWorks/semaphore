package redisstore_test

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const keyN = "k:{n}"

// clientOf returns a client of the server that the test closes.
func clientOf(t *testing.T, addr string) *redis.Client {
	t.Helper()

	client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})

	t.Cleanup(func() { _ = client.Close() })

	return client
}

func TestStore_contract(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	segmentstest.RunContract(t, func(t *testing.T) (store.Store, segmentstest.ExpireFunc) {
		t.Helper()

		client := clientOf(t, srv.Addr())

		backend, err := redisstore.New(client)
		require.NoError(t, err)

		return backend, func(ctx context.Context, t *testing.T, ref *store.Ref) {
			t.Helper()

			keys, keysErr := segmentadmin.ImportKeys(ref.Key, "")
			require.NoError(t, keysErr)
			require.NoError(t, client.Del(ctx, keys.Lock).Err())
		}
	})
}

func TestStore_writerNoChange(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	segmenttest.RunNoChange(t, func(t *testing.T) store.Store {
		t.Helper()

		backend, err := redisstore.New(clientOf(t, srv.Addr()))
		require.NoError(t, err)

		return backend
	})
}

func TestStore_writerDamagedMeta(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	segmenttest.RunDamagedMeta(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
		t.Helper()

		client := clientOf(t, srv.Addr())

		backend, err := redisstore.New(client)
		require.NoError(t, err)

		return backend, segmenttest.NewRedisRaw(client)
	})
}

func TestNew(t *testing.T) {
	t.Parallel()

	backend, err := redisstore.New(nil)
	require.ErrorIs(t, err, redisstore.ErrNilClient)
	assert.Nil(t, backend)
}

// unreachable is an address that no test connects to: the clients are made and never used.
const unreachable = "127.0.0.1:1"

func TestNew_retries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  redis.UniversalClient
		wantErr error
		name    string
	}{
		{name: "no retries", client: redis.NewClient(&redis.Options{Addr: unreachable, MaxRetries: -1})},
		{
			name: "the default retries", client: redis.NewClient(&redis.Options{Addr: unreachable}),
			wantErr: redisstore.ErrRetries,
		},
		{
			name:    "two retries",
			client:  redis.NewClient(&redis.Options{Addr: unreachable, MaxRetries: 2}),
			wantErr: redisstore.ErrRetries,
		},
		{
			name:   "a cluster with the default (none)",
			client: redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{unreachable}, MaxRetries: -1}),
		},
		{
			name:    "a cluster with two retries",
			client:  redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{unreachable}, MaxRetries: 2}),
			wantErr: redisstore.ErrRetries,
		},
		{
			name: "a sentinel client with the default retries",
			client: redis.NewFailoverClient(&redis.FailoverOptions{
				MasterName: "m", SentinelAddrs: []string{unreachable},
			}),
			wantErr: redisstore.ErrRetries,
		},
		{
			name:   "another kind of client is taken on trust",
			client: redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"ring-a": unreachable}}),
		},
		{
			name: "a sentinel client with no retries",
			client: redis.NewFailoverClient(&redis.FailoverOptions{
				MasterName: "m", SentinelAddrs: []string{unreachable}, MaxRetries: -1,
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			t.Cleanup(func() { _ = tt.client.Close() })

			backend, err := redisstore.New(tt.client)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, backend)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, backend)
		})
	}
}

func TestStore_stopped(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	backend, err := redisstore.New(clientOf(t, srv.Addr()))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	nothing := func([]string) error { return nil }
	change := &store.Change{Token: "t", Batches: [][]string{{"a"}}}

	for _, layout := range []store.Layout{store.LayoutSet, store.LayoutKeys} {
		ref := &store.Ref{Name: "n", Key: keyN, Layout: layout}

		_, err = backend.Lock(ctx, ref, "t", time.Minute)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, backend.Unlock(ctx, ref, "t"), context.Canceled)
		require.ErrorIs(t, backend.Scan(ctx, ref, nothing), context.Canceled)

		_, err = backend.Contains(ctx, ref, []string{"a"})
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, segmentadmin.ErrStore)

		_, _, err = backend.Apply(ctx, ref, change)
		require.ErrorIs(t, err, context.Canceled)

		change.Remove = true
		_, _, err = backend.Apply(ctx, ref, change)
		require.ErrorIs(t, err, context.Canceled)

		change.Remove = false

		_, _, err = backend.Count(ctx, ref, 1)
		require.ErrorIs(t, err, context.Canceled)
	}

	set := &store.Ref{Name: "n", Key: keyN, Layout: store.LayoutSet}
	rep := &store.Replacement{IDs: slices.Values([]string{"a"}), Token: "t"}

	_, err = backend.Replace(ctx, set, rep)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, backend.Announce(ctx, "v", "x"), context.Canceled)

	_, _, err = backend.Value(ctx, "v")
	require.ErrorIs(t, err, context.Canceled)

	_, err = backend.WriteMeta(ctx, "m", &store.MetaWrite{})
	require.ErrorIs(t, err, context.Canceled)

	_, _, err = backend.Meta(ctx, "m")
	require.ErrorIs(t, err, context.Canceled)

	_, err = backend.SetPending(ctx, "m", "x")
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, backend.ClearPending(ctx, "m", "x"), context.Canceled)
}

func TestStore_Meta_pendingOnly(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)
	srv.SeedHash("m", map[string]string{"pending": "one"})

	backend, err := redisstore.New(clientOf(t, srv.Addr()))
	require.NoError(t, err)

	meta, found, err := backend.Meta(t.Context(), "m")
	require.NoError(t, err)
	assert.Equal(t, [2]any{store.Meta{Pending: "one"}, false}, [2]any{meta, found})
}

func TestStore_Replace_keys(t *testing.T) {
	t.Parallel()

	backend, err := redisstore.New(clientOf(t, admintest.StartStub(t, false).Addr()))
	require.NoError(t, err)

	_, err = backend.Replace(
		t.Context(),
		&store.Ref{Name: "n", Key: "k:", Layout: store.LayoutKeys},
		&store.Replacement{},
	)
	require.ErrorIs(t, err, redisstore.ErrUnsupported)
}

func TestStore_Meta_malformed(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)
	srv.SeedHash("m", map[string]string{"version": "1", "updatedAt": "yesterday", "layout": "set", "mode": "lookup"})

	backend, err := redisstore.New(clientOf(t, srv.Addr()))
	require.NoError(t, err)

	_, found, err := backend.Meta(t.Context(), "m")
	require.ErrorIs(t, err, redisproto.ErrBadMeta)
	assert.True(t, found)
}

func TestStore_pipelines(t *testing.T) {
	t.Parallel()

	const members = 2500

	srv := admintest.StartStub(t, false)

	backend, err := redisstore.New(clientOf(t, srv.Addr()))
	require.NoError(t, err)

	ctx := t.Context()
	ref := &store.Ref{Name: "n", Key: "k:", Layout: store.LayoutKeys}
	ids := make([]string, members)

	for i := range ids {
		ids[i] = "id-" + strconv.Itoa(i)
	}

	held, err := backend.Lock(ctx, ref, "t", time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	changed, held, err := backend.Apply(ctx, ref, &store.Change{
		Token: "t", Batches: slices.Collect(slices.Chunk(ids, 1000)), TTL: time.Minute,
	})
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(members), true}, [2]any{changed, held})

	counted, more, err := backend.Count(ctx, ref, 100)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(100), true}, [2]any{counted, more}) // the count stops at its limit

	changed, held, err = backend.Apply(ctx, ref, &store.Change{
		Token: "t", Batches: slices.Collect(slices.Chunk(ids, 1000)), TTL: time.Minute, Remove: true,
	})
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(members), true}, [2]any{changed, held})

	// 2500 member keys go out in 3 UNLINK commands, not 2500; the lock is one script run to take it and one to check it
	// before each of the two writes
	assert.Equal(t, 3, srv.Commands("UNLINK"))
	assert.Equal(t, 3, srv.Commands("EVAL"))
}

// releaseEval is the number of the script run that releases the lock of a swap in the stub.
const releaseEval = 6

func TestStore_Replace_releaseFails(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	backend, err := redisstore.New(clientOf(t, srv.Addr()))
	require.NoError(t, err)

	ref := &store.Ref{Name: "n", Key: keyN, Layout: store.LayoutSet}

	held, err := backend.Lock(t.Context(), ref, "t", time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	// the stub counts every script run: the sixth since the lock is the release of the lock at the end of the swap
	srv.RefuseEval(releaseEval)

	writes, err := backend.Replace(t.Context(), ref, &store.Replacement{
		IDs: slices.Values([]string{"a", "b"}), Token: "t", BatchSize: 10, TTL: time.Minute,
	})
	require.ErrorIs(t, err, store.ErrNotReleased)
	assert.Positive(t, writes)

	members := 0

	require.NoError(t, backend.Scan(t.Context(), ref, func(ids []string) error {
		members += len(ids)

		return nil
	}))
	assert.Equal(t, 2, members) // the swap happened
}

// TestStore_unshareableKey pins that a key whose hash tag a lock key cannot share is refused by every call that needs
// the lock or the import keys, before any command.
func TestStore_unshareableKey(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	backend, err := redisstore.New(clientOf(t, srv.Addr()))
	require.NoError(t, err)

	ctx := t.Context()
	change := &store.Change{Token: "t", Batches: [][]string{{"a"}}, TTL: time.Minute}
	nothing := func([]string) error { return nil }

	for _, layout := range []store.Layout{store.LayoutSet, store.LayoutKeys} {
		ref := &store.Ref{Name: "n", Key: "x{}y", Layout: layout}

		_, err = backend.Lock(ctx, ref, "t", time.Minute)
		require.ErrorIs(t, err, segmentadmin.ErrNoSlotTag)
		require.ErrorIs(t, backend.Unlock(ctx, ref, "t"), segmentadmin.ErrNoSlotTag)

		_, _, err = backend.Apply(ctx, ref, change)
		require.ErrorIs(t, err, segmentadmin.ErrNoSlotTag)

		_, _, err = backend.Count(ctx, ref, 1)
		if layout == store.LayoutKeys {
			require.ErrorIs(t, err, segmentadmin.ErrNoSlotTag)
			require.ErrorIs(t, backend.Scan(ctx, ref, nothing), segmentadmin.ErrNoSlotTag)
		} else {
			require.NoError(t, err)
		}
	}

	assert.Zero(t, srv.Commands("EVAL")+srv.Commands("SCAN"))
}
