package redisstore_test

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
)

// parityDrivers are the clients of the two drivers and the exporter that writes through the first.
type parityDrivers struct {
	viaRedis  redis.UniversalClient
	viaValkey valkey.Client
	exporter  *redisexporter.Exporter
}

// parityClients dials a go-redis client and a valkey-go client on one server, and builds the redis exporter that
// writes through the first. This file holds the driver packages, which share their names with the adapters; the test
// that uses the adapters never names a driver type.
func parityClients(t *testing.T, addr, prefix string) parityDrivers {
	t.Helper()

	client := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs: []string{addr}, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
	})

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	other, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{addr}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(other.Close)

	exp := &redisexporter.Exporter{
		Dial:            func() (redis.UniversalClient, error) { return client, nil },
		KeyPrefix:       prefix,
		HourlyRetention: usagefold.DefaultHourlyRetention,
		DailyRetention:  usagefold.DefaultDailyRetention,
		Now:             now,
	}

	return parityDrivers{viaRedis: client, viaValkey: other, exporter: exp}
}
