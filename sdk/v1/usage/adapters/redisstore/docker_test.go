//go:build docker

package redisstore_test

import (
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// The flag set of the round trip.
const realSet = "default"

// prefixOf gives each test its own key prefix on a shared real server, so that a case starts on an empty store.
func prefixOf(t *testing.T) string {
	t.Helper()

	return "t:" + strings.NewReplacer("/", ":", " ", "_").Replace(t.Name())
}

// realStore makes a store of the adapter on a real server, with the seeder that writes the way the exporter does.
func realStore(srv *segmenttest.Server) func(t *testing.T) (usage.Store, usagetest.Seeder) {
	return func(t *testing.T) (usage.Store, usagetest.Seeder) {
		t.Helper()

		client := redis.NewUniversalClient(srv.RedisOptions())

		t.Cleanup(func() { assert.NoError(t, client.Close()) })

		prefix := prefixOf(t)

		store, err := redisstore.New(client, redisstore.WithKeyPrefix(prefix))
		require.NoError(t, err)

		keys, err := layout.New(prefix)
		require.NoError(t, err)

		return store, seeder{tb: t, client: client, keys: keys}
	}
}

func servers() map[string]func(t *testing.T) *segmenttest.Server {
	return map[string]func(t *testing.T) *segmenttest.Server{
		"single": func(t *testing.T) *segmenttest.Server {
			t.Helper()

			return segmenttest.StartServer(t, segmenttest.RedisImage)
		},
		"cluster": func(t *testing.T) *segmenttest.Server {
			t.Helper()

			return segmenttest.StartCluster(t)
		},
	}
}

func TestStore_ContractRealRedis(t *testing.T) {
	t.Parallel()

	for name, start := range servers() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			usagetest.RunStoreContract(t, realStore(start(t)))
		})
	}
}

// TestRoundTrip_Real writes with the relay's redis exporter and reads back with the client on the adapter, on a real
// server and on a real cluster.
func TestRoundTrip_Real(t *testing.T) {
	t.Parallel()

	for name, start := range servers() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			roundTrip(t, start(t))
		})
	}
}

func roundTrip(t *testing.T, srv *segmenttest.Server) {
	t.Helper()

	rec := func(set, key string, count int64, used time.Time) exporter.ExportableEvent {
		return exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     set,
			Key:         key,
			Count:       count,
			LastUsed:    used,
			WindowStart: used.Add(-time.Minute),
			WindowEnd:   used,
		})
	}

	exp := &redisexporter.Exporter{
		Dial: func() (redis.UniversalClient, error) {
			return redis.NewUniversalClient(srv.RedisOptions()), nil
		},
		KeyPrefix:       prefixOf(t),
		HourlyRetention: usagefold.DefaultHourlyRetention,
		DailyRetention:  usagefold.DefaultDailyRetention,
		Now:             now,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{
		rec(realSet, flagCheckout, 5, day(nowDay-1, 9)),
		rec(realSet, flagCheckout, 7, day(nowDay-1, 10)),
		rec(realSet, "legacy", 3, day(nowDay-1, 9)),
		rec("other", "beta", 100, day(nowDay, 2)),
	}))

	client := redis.NewUniversalClient(srv.RedisOptions())

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	store, err := redisstore.New(client, redisstore.WithKeyPrefix(prefixOf(t)))
	require.NoError(t, err)

	reader := usage.New(store, usage.WithClock(now))

	totals, err := reader.FlagsFrom(t.Context(), day(nowDay-1, 0),
		usage.FlagSet{Name: realSet}, usage.Flag{FlagSet: "other", Key: "beta"})
	require.NoError(t, err)
	require.Len(t, totals, 3)
	assert.Equal(t, []int64{12, 3, 100}, []int64{totals[0].Count, totals[1].Count, totals[2].Count})
	assert.Equal(t, flagCheckout, totals[0].Flag.Key)

	last, err := reader.LastUsed(t.Context(),
		usage.Flag{FlagSet: realSet, Key: flagCheckout}, usage.Flag{FlagSet: realSet, Key: realGhost})
	require.NoError(t, err)
	assert.Equal(t, day(nowDay-1, 10), last[0].At)
	assert.False(t, last[1].Seen)

	never, err := reader.NeverUsed(t.Context(),
		usage.Flag{FlagSet: realSet, Key: flagCheckout}, usage.Flag{FlagSet: realSet, Key: realGhost})
	require.NoError(t, err)
	assert.Equal(t, []usage.Flag{{FlagSet: realSet, Key: realGhost}}, never)

	page, err := reader.UnusedSince(t.Context(), usage.FlagSet{Name: realSet}, day(nowDay, 0), usage.Page{})
	require.NoError(t, err)
	assert.Len(t, page.Flags, 2)
}
