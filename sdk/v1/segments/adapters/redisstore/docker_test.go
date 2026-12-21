//go:build docker

package redisstore_test

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The names of the servers of the rows.
const (
	nodeRedis  = "a Redis node"
	nodeValkey = "a Valkey node"
)

// TestDocker_contract runs the store contract against a real Redis node and a real Valkey node through go-redis.
func TestDocker_contract(t *testing.T) {
	t.Parallel()

	for name, image := range map[string]string{
		nodeRedis:  segmenttest.RedisImage,
		nodeValkey: segmenttest.ValkeyImage,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv := segmenttest.StartServer(t, image)
			client := redis.NewUniversalClient(srv.RedisOptions())

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = client.Close() })

			segmentstest.RunContract(t, func(t *testing.T) (store.Store, segmentstest.ExpireFunc) {
				t.Helper()

				backend, err := redisstore.New(client)
				require.NoError(t, err)

				return backend, func(ctx context.Context, t *testing.T, ref *store.Ref) {
					t.Helper()

					keys, keysErr := segmentadmin.ImportKeys(ref.Key, "")
					require.NoError(t, keysErr)
					require.NoError(t, client.Del(ctx, keys.Lock).Err())
				}
			})
		})
	}
}

// TestDocker_writerSuites runs the suites of the writer (a call that changes nothing, a damaged metadata record)
// against a real Redis node and a real Valkey node through go-redis. A cluster is not covered.
func TestDocker_writerSuites(t *testing.T) {
	t.Parallel()

	for name, image := range map[string]string{
		nodeRedis:  segmenttest.RedisImage,
		nodeValkey: segmenttest.ValkeyImage,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv := segmenttest.StartServer(t, image)
			client := redis.NewUniversalClient(srv.RedisOptions())

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = client.Close() })

			segmenttest.RunNoChange(t, func(t *testing.T) store.Store {
				t.Helper()

				backend, err := redisstore.New(client)
				require.NoError(t, err)

				return backend
			})

			segmenttest.RunDamagedMeta(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
				t.Helper()

				backend, err := redisstore.New(client)
				require.NoError(t, err)

				return backend, segmenttest.NewRedisRaw(client)
			})

			// the lock always expires, on the clock of a real server (one row waits about a second)
			segmenttest.RunLockExpiry(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
				t.Helper()

				backend, err := redisstore.New(client)
				require.NoError(t, err)

				return backend, segmenttest.NewRedisRaw(client)
			}, true)

			// a lock key without an expiry gets one from the next call of its holder
			segmenttest.RunLockHealed(t, func(t *testing.T) (store.Store, segmenttest.Raw) {
				t.Helper()

				backend, err := redisstore.New(client)
				require.NoError(t, err)

				return backend, segmenttest.NewRedisRaw(client)
			})
		})
	}
}

// TestDocker_readBack runs the read-back rows against a real Redis node and a real Valkey node through go-redis.
func TestDocker_readBack(t *testing.T) {
	t.Parallel()

	for name, image := range map[string]string{
		nodeRedis:  segmenttest.RedisImage,
		nodeValkey: segmenttest.ValkeyImage,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv := segmenttest.StartServer(t, image)

			runRedisReadBack(t, func(t *testing.T) *redis.Client {
				t.Helper()

				return clientOf(t, srv.RedisOptions().Addrs[0])
			})
		})
	}
}
