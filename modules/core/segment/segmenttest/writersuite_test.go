package segmenttest_test

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// TestRunNoChange runs the suite against the in-memory store, which passes it.
func TestRunNoChange(t *testing.T) {
	t.Parallel()

	segmenttest.RunNoChange(t, func(*testing.T) store.Store { return segmentstest.NewMemory() })
}

// TestRunDamagedMeta runs the suite against the emulated server through both clients, and the raw helpers with it.
func TestRunDamagedMeta(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	t.Run("valkey-go", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunDamagedMeta(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
			t.Helper()

			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{srv.Addr()}, ForceSingleClient: true, DisableCache: true,
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)

			backend, err := valkeystore.New(client)
			require.NoError(t, err)

			return backend, segmenttest.NewValkeyRaw(client)
		})
	})

	t.Run("go-redis", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunDamagedMeta(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
			t.Helper()

			client := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			backend, err := redisstore.New(client)
			require.NoError(t, err)

			return backend, segmenttest.NewRedisRaw(client)
		})
	})
}

// TestRunLockExpiry runs the rows of the lock against the emulated server through both clients (no real time).
func TestRunLockExpiry(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	t.Run("valkey-go", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunLockExpiry(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
			t.Helper()

			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{srv.Addr()}, ForceSingleClient: true, DisableCache: true,
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)

			backend, err := valkeystore.New(client)
			require.NoError(t, err)

			return backend, segmenttest.NewValkeyRaw(client)
		}, false)

		segmenttest.RunLockHealed(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
			t.Helper()

			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{srv.Addr()}, ForceSingleClient: true, DisableCache: true,
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)

			backend, err := valkeystore.New(client)
			require.NoError(t, err)

			return backend, segmenttest.NewValkeyRaw(client)
		})
	})

	t.Run("go-redis", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunLockExpiry(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
			t.Helper()

			client := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			backend, err := redisstore.New(client)
			require.NoError(t, err)

			return backend, segmenttest.NewRedisRaw(client)
		}, false)

		segmenttest.RunLockHealed(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
			t.Helper()

			client := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			backend, err := redisstore.New(client)
			require.NoError(t, err)

			return backend, segmenttest.NewRedisRaw(client)
		})
	})
}
