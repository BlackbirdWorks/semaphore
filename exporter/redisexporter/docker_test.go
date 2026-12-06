//go:build docker

package redisexporter_test

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// TestExporter_Export_RealServer writes a batch to a real server and reads the keys back with plain commands.
func TestExporter_Export_RealServer(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.RedisImage)

	exp := &redisexporter.Exporter{
		Dial:      func() (redis.UniversalClient, error) { return redis.NewUniversalClient(srv.RedisOptions()), nil },
		KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: 24 * time.Hour, LastUsedRetention: 48 * time.Hour,
		Now: now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	recent := now().Add(-30*time.Second + 250*time.Millisecond)
	events := []exporter.ExportableEvent{usage("s", "f", 2, recent), usage("s", "f", 3, recent.Add(-time.Second)),
		usage("s", "g", 1, recent)}

	require.NoError(t, exp.Export(t.Context(), events))
	require.NoError(t, exp.Export(t.Context(), events), "a second flush adds up")

	client := redis.NewUniversalClient(srv.RedisOptions())

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	hour := "p:v1:{s}:h:" + recent.Format("2006-01-02T15")
	counts, err := client.HGetAll(t.Context(), hour).Result()
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"f": "10", "g": "2"}, counts)

	expiry, err := client.ExpireTime(t.Context(), hour).Result()
	require.NoError(t, err)
	assert.Equal(t, recent.Truncate(time.Hour).Add(2*time.Hour).Unix(), int64(expiry.Seconds()))

	lastKey := "p:v1:{s}:last"
	score, err := client.ZScore(t.Context(), lastKey, "f").Result()
	require.NoError(t, err)
	assert.InDelta(t, float64(recent.Unix()), score, 0)

	lastExpiry, err := client.ExpireTime(t.Context(), lastKey).Result()
	require.NoError(t, err)
	assert.Equal(t, now().Add(48*time.Hour).Unix(), int64(lastExpiry.Seconds()))
}
