//go:build docker

package segment_test

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

// TestDocker_write runs the rows of the write commands against a real Valkey and a real Redis: the keys layout import,
// the diff on both layouts, the dry run that writes nothing, add, remove and bump, and the metadata that they agree on.
func TestDocker_write(t *testing.T) {
	t.Parallel()

	runWriteCases(t, "valkey", func(t *testing.T) connectFunc {
		t.Helper()

		srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

		return func() *segment.Backend {
			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)

			seg, err := valkeystore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: valkeyadmin.New(client), Segments: seg}
		}
	})

	runWriteCases(t, "redis", func(t *testing.T) connectFunc {
		t.Helper()

		srv := segmenttest.StartServer(t, segmenttest.RedisImage)

		return func() *segment.Backend {
			client := redis.NewUniversalClient(srv.RedisOptions())

			seg, err := redisstore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: redisadmin.New(client), Segments: seg}
		}
	})
}

// TestDocker_swapRecordsTheMetadata: the atomic swap records the metadata on a real Valkey and a real Redis, and the
// identical diff import after it writes nothing.
func TestDocker_swapRecordsTheMetadata(t *testing.T) {
	t.Parallel()

	t.Run("valkey", func(t *testing.T) {
		t.Parallel()

		srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

		assertSwapRecords(t, func() *segment.Backend {
			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)

			seg, err := valkeystore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: valkeyadmin.New(client), Segments: seg}
		})
	})

	t.Run("redis", func(t *testing.T) {
		t.Parallel()

		srv := segmenttest.StartServer(t, segmenttest.RedisImage)

		assertSwapRecords(t, func() *segment.Backend {
			client := redis.NewUniversalClient(srv.RedisOptions())

			seg, err := redisstore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: redisadmin.New(client), Segments: seg}
		})
	})
}
