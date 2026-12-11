package admintest_test

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

// TestStub runs the shared cases on both clients: the stub and the cases are code of this package.
func TestStub(t *testing.T) {
	t.Parallel()

	tests := []struct {
		newStore func(t *testing.T, addr string) segmentadmin.Store
		name     string
	}{
		{name: "valkey", newStore: func(t *testing.T, addr string) segmentadmin.Store {
			t.Helper()

			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{addr}, ForceSingleClient: true, DisableCache: true,
			})
			require.NoError(t, err)

			return valkeyadmin.New(client)
		}},
		{name: "redis", newStore: func(_ *testing.T, addr string) segmentadmin.Store {
			return redisadmin.New(redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1}))
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			t.Run("cases", func(t *testing.T) {
				t.Parallel()

				admintest.RunStoreCases(t, func(t *testing.T) segmentadmin.Store {
					t.Helper()

					return tt.newStore(t, admintest.StartStub(t, false).Addr())
				})
			})
			t.Run("unlink fallback", func(t *testing.T) {
				t.Parallel()

				admintest.RunUnlinkFallback(t, tt.newStore)
			})
			t.Run("unlink refused", func(t *testing.T) {
				t.Parallel()

				admintest.RunUnlinkRefused(t, tt.newStore)
			})
			t.Run("unlink partial", func(t *testing.T) {
				t.Parallel()

				admintest.RunUnlinkPartial(t, tt.newStore)
			})
			t.Run("apply partial", func(t *testing.T) {
				t.Parallel()

				admintest.RunApplyPartial(t, tt.newStore)
			})
			t.Run("unlink pipelined", func(t *testing.T) {
				t.Parallel()

				admintest.RunUnlinkPipelined(t, tt.newStore)
			})
			t.Run("wrong type", func(t *testing.T) {
				t.Parallel()

				admintest.RunWrongType(t, tt.newStore)
			})
			t.Run("server down", func(t *testing.T) {
				t.Parallel()

				admintest.RunServerDown(t, tt.newStore)
			})
		})
	}
}

func TestStub_memberChecks(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})

	t.Cleanup(func() { require.NoError(t, client.Close()) })

	require.NoError(t, client.SAdd(t.Context(), "k:{s}", "a", "b").Err())
	require.NoError(t, client.Set(t.Context(), "p:1", "1", 0).Err())

	got, err := client.SMIsMember(t.Context(), "k:{s}", "a", "z", "b").Result()
	require.NoError(t, err)
	require.Equal(t, []bool{true, false, true}, got)

	count, err := client.Exists(t.Context(), "p:1", "p:2", "k:{s}").Result()
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
}
