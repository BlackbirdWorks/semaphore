package corehttp_test

import (
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// opsRedisUsageStore is [opsUsageStore] written by the redis exporter.
func opsRedisUsageStore(tb testing.TB) *valkeyfake.Store {
	tb.Helper()

	store := valkeyfake.Start(tb, usageEpoch)

	exp := &redisexporter.Exporter{
		Dial: func() (redis.UniversalClient, error) {
			return redis.NewUniversalClient(&redis.UniversalOptions{
				Addrs: []string{store.Addr()}, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
			}), nil
		},
		KeyPrefix:         opsUsagePrefix,
		HourlyRetention:   usagefold.DefaultHourlyRetention,
		DailyRetention:    usagefold.DefaultDailyRetention,
		LastUsedRetention: usagefold.DefaultLastUsedRetention,
		Now:               usageEpoch,
	}

	tb.Cleanup(func() { assert.NoError(tb, exp.Close()) })

	record := func(flag string, count int64, used time.Time) exporter.ExportableEvent {
		return exporter.NewUsageEvent(setName, flag, count, used, used.Add(-time.Minute), used)
	}

	hour := usageEpoch().Add(-time.Hour)

	require.NoError(tb, exp.Export(tb.Context(), []exporter.ExportableEvent{
		record("flag-0", 5, hour),
		record("flag-1", 3, hour.Add(30*time.Minute)),
		record("flag-0", 2, hour.Add(time.Hour-time.Second)),
	}))

	return store
}

// opsRedisUsageRig is a relay whose only usage exporter is of kind redis.
func opsRedisUsageRig(tb testing.TB, address string) *v2 {
	tb.Helper()

	return buildV2(tb, &v2Options{
		flags: loadtest.ManyFlagsYAML(3),
		connections: "  usagestore: {type: redis, addresses: [\"" + address + "\"]," +
			" timeouts: {connect: 1s}}\n",
		usage: &usageOptions{
			now: usageEpoch,
			more: "  redisusage: {kind: redis, connection: usagestore, eventType: usage, keyPrefix: " +
				opsUsagePrefix + "}\n",
		},
	}, nil)
}

// TestUsageOps_RedisExporter: the usage routes answer for a flag set whose only usage exporter is of kind redis, with
// the same JSON as for a valkey exporter, and a redis that does not answer is a 503 whose body names no address.
func TestUsageOps_RedisExporter(t *testing.T) {
	t.Parallel()

	rig := opsRedisUsageRig(t, opsRedisUsageStore(t).Addr())

	tests := []struct {
		name string
		path string
		want string
	}{
		{
			name: "totals", path: opsUsageFlags + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7,"flag-1":3},` +
				`"flagSet":"tenant","exporter":"redisusage","resolution":"hour","partial":false}`,
		},
		{
			name: "one flag", path: opsUsageFlag + opsUsageWindow(),
			want: `{"period":{"from":"{from}","to":"{to}"},"counts":{"flag-0":7},` +
				`"flagSet":"tenant","exporter":"redisusage","resolution":"hour","partial":false}`,
		},
		{
			name: "last use", path: opsUsageLast + "?keys=flag-0&keys=flag-2",
			want: `{"lastUsed":{"flag-0":"{lastA}"},"flagSet":"tenant","exporter":"redisusage"}`,
		},
		{
			name: "unused", path: opsUsageUnused + "?since=" + opsInstant(0),
			want: `{"since":"{mid}","horizon":"{horizon}","flagSet":"tenant","exporter":"redisusage",` +
				`"neverUsed":["flag-2"],"flags":[{"lastUsed":"{lastB}","flag":"flag-1"},` +
				`{"lastUsed":"{lastA}","flag":"flag-0"}]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, body := opsGet(t, rig.opsURL, tt.path, adminKey)
			assert.Equal(t, http.StatusOK, status, body)
			assert.JSONEq(t, opsAnswer(tt.want), body)
		})
	}
}

func TestUsageOps_RedisDown(t *testing.T) {
	t.Parallel()

	// an address that nothing listens on: the port of a listener that is closed
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gone := listener.Addr().String()
	require.NoError(t, listener.Close())

	rig := opsRedisUsageRig(t, gone)

	status, body := opsGet(t, rig.opsURL, opsUsageLast, adminKey)
	assert.Equal(t, http.StatusServiceUnavailable, status, body)
	assert.NotContains(t, body, "127.0.0.1")
}
