package redisexporter_test

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
)

// unreachable is a port that nothing listens on: the clients of these rows are checked when they are handed in, before
// any command is sent.
const unreachable = "127.0.0.1:1"

// A client that resends a command is refused at the first export, and so is a type that cannot run a transaction; a
// client with the retries off is let through (the export then fails on the store, not on the client).
func TestExporter_Export_RefusesUnsafeClients(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  func() redis.UniversalClient
		wantErr error
		wantMsg string
		name    string
	}{
		{
			name: "single server, retries off",
			client: func() redis.UniversalClient {
				return redis.NewClient(&redis.Options{Addr: unreachable, MaxRetries: -1})
			},
		},
		{
			name:    "single server, default retries",
			client:  func() redis.UniversalClient { return redis.NewClient(&redis.Options{Addr: unreachable}) },
			wantErr: redisexporter.ErrRetries,
		},
		{
			name:    "single server, 2 retries",
			client:  func() redis.UniversalClient { return redis.NewClient(&redis.Options{Addr: unreachable, MaxRetries: 2}) },
			wantErr: redisexporter.ErrRetries,
		},
		{
			name: "cluster, retries unset",
			client: func() redis.UniversalClient {
				return redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{unreachable}})
			},
		},
		{
			name: "cluster, 2 retries",
			client: func() redis.UniversalClient {
				return redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{unreachable}, MaxRetries: 2})
			},
			wantErr: redisexporter.ErrRetries,
		},
		{
			name: "failover client, retries off",
			client: func() redis.UniversalClient {
				return redis.NewFailoverClient(&redis.FailoverOptions{
					MasterName: "m", SentinelAddrs: []string{unreachable}, MaxRetries: -1,
				})
			},
		},
		{
			name: "failover client, default retries",
			client: func() redis.UniversalClient {
				return redis.NewFailoverClient(
					&redis.FailoverOptions{MasterName: "m", SentinelAddrs: []string{unreachable}},
				)
			},
			wantErr: redisexporter.ErrRetries,
		},
		{
			name: "ring",
			client: func() redis.UniversalClient {
				return redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"a": unreachable}, MaxRetries: -1})
			},
			wantErr: redisexporter.ErrUnsupportedClient,
			wantMsg: "*redis.Ring",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dialed redis.UniversalClient

			exp := &redisexporter.Exporter{
				Dial: func() (redis.UniversalClient, error) {
					dialed = tt.client()

					return dialed, nil
				},
				KeyPrefix: "p", HourlyRetention: time.Hour, Now: now, Timeout: 200 * time.Millisecond,
			}

			t.Cleanup(func() { assert.NoError(t, exp.Close()) })

			err := exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 1, now())})
			require.Error(t, err)

			if tt.wantErr == nil {
				require.NotErrorIs(t, err, redisexporter.ErrRetries)
				require.NotErrorIs(t, err, redisexporter.ErrUnsupportedClient)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
			assert.Contains(t, err.Error(), tt.wantMsg)
			assert.Zero(t, exp.RoundTrips(), "nothing is sent")
			require.Error(t, dialed.Ping(t.Context()).Err(), "the refused client was closed")
		})
	}
}
