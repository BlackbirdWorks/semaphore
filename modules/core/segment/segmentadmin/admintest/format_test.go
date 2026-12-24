package admintest_test

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

func TestStore_FormatRefusalAndVersionOnly(t *testing.T) {
	t.Parallel()

	clients := []struct {
		newStore func(t *testing.T, addr string) segmentadmin.Store
		name     string
	}{
		{name: "valkey", newStore: func(t *testing.T, addr string) segmentadmin.Store {
			t.Helper()

			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{addr}, ForceSingleClient: true, DisableCache: true,
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)

			return valkeyadmin.New(client)
		}},
		{name: "redis", newStore: func(t *testing.T, addr string) segmentadmin.Store {
			t.Helper()

			client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			return redisadmin.New(client)
		}},
	}

	formats := []string{"2", "abc", "0", "01"}

	for _, client := range clients {
		t.Run(client.name, func(t *testing.T) {
			t.Parallel()

			t.Run("refuses unsupported format on WriteMeta and SetPending", func(t *testing.T) {
				t.Parallel()

				for _, rawFmt := range formats {
					t.Run("format_"+rawFmt, func(t *testing.T) {
						t.Parallel()

						srv := admintest.StartStub(t, false)
						seed := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})

						t.Cleanup(func() { assert.NoError(t, seed.Close()) })

						store := client.newStore(t, srv.Addr())
						keys, err := segmentadmin.ImportKeys("seg:{fmt}", "t1")
						require.NoError(t, err)

						held, err := store.Lock(t.Context(), keys.Lock, token, time.Minute)
						require.NoError(t, err)
						require.True(t, held)

						guard := &segmentadmin.Guard{Lock: keys.Lock, Token: token}
						metaKey := "seg:{fmt}:meta"
						require.NoError(t, seed.HSet(t.Context(), metaKey, "format", rawFmt,
							redisproto.MetaFieldVersion, "5").Err())

						_, err = store.SetPending(t.Context(), guard, metaKey, "p-1")
						require.ErrorIs(t, err, segmentadmin.ErrUnsupportedFormat)

						_, err = store.WriteMeta(t.Context(), guard, metaKey, &segmentadmin.MetaWrite{
							UpdatedAt: "2026-12-09T14:00:00Z",
							Layout:    "set", Mode: "snapshot",
							Format: segment.MetaFormat, Normalize: "trimLower", MaxIDBytes: 512, Writer: "v1.0.0",
						})
						require.ErrorIs(t, err, segmentadmin.ErrUnsupportedFormat)

						got, err := seed.HGetAll(t.Context(), metaKey).Result()
						require.NoError(t, err)
						assert.Equal(t, map[string]string{"format": rawFmt, redisproto.MetaFieldVersion: "5"}, got)
					})
				}
			})

			t.Run("VersionOnly leaves format and writer hints untouched", func(t *testing.T) {
				t.Parallel()

				srv := admintest.StartStub(t, false)
				seed := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})

				t.Cleanup(func() { assert.NoError(t, seed.Close()) })

				store := client.newStore(t, srv.Addr())
				keys, err := segmentadmin.ImportKeys("seg:{vo}", "t1")
				require.NoError(t, err)

				held, err := store.Lock(t.Context(), keys.Lock, otherToken, time.Minute)
				require.NoError(t, err)
				require.True(t, held)

				guard := &segmentadmin.Guard{Lock: keys.Lock, Token: otherToken}
				metaKey := "seg:{vo}:meta"
				require.NoError(t, seed.HSet(t.Context(), metaKey,
					redisproto.MetaFieldVersion, "3", "updatedAt", "2026-12-09T14:00:00Z", "layout", "set",
					"mode", "snapshot", "format", "1", "normalize", "trimLower", "maxIdBytes", "256",
					"writer", "v0.9.0",
				).Err())

				ver, err := store.WriteMeta(t.Context(), guard, metaKey, &segmentadmin.MetaWrite{
					UpdatedAt:   "2026-12-09T14:05:00Z",
					Layout:      "keys",
					Mode:        "lookup",
					VersionOnly: true,
					Format:      segment.MetaFormat,
					Normalize:   "none",
					MaxIDBytes:  512,
					Writer:      "v1.0.0",
				})
				require.NoError(t, err)
				assert.Equal(t, int64(4), ver)

				got, err := seed.HGetAll(t.Context(), metaKey).Result()
				require.NoError(t, err)
				assert.Equal(t, "1", got["format"])
				assert.Equal(t, "trimLower", got["normalize"])
				assert.Equal(t, "256", got["maxIdBytes"])
				assert.Equal(t, "v0.9.0", got["writer"])
				assert.Equal(t, "set", got["layout"])
				assert.Equal(t, "snapshot", got["mode"])
			})
		})
	}
}
