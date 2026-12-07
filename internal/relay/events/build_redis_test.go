package events_test

import (
	"context"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

const redisConnections = `version: 2
connections:
  store: {type: redis, addresses: ["127.0.0.1:1"], password: {fromEnv: VK_PASS}}
  other: {type: valkey, addresses: ["127.0.0.1:2"]}
`

func TestBuilder_RedisExporter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		body       string
		wantPrefix string
		wantHourly time.Duration
		wantDaily  time.Duration
		wantLast   time.Duration
	}{
		{
			name:       "redis defaults",
			body:       "{kind: redis, connection: store, eventType: usage}",
			wantPrefix: redisexporter.DefaultKeyPrefix, wantHourly: 7 * 24 * time.Hour, wantDaily: 30 * 24 * time.Hour,
			wantLast: 365 * 24 * time.Hour,
		},
		{
			name: "redis with every setting",
			body: "{kind: redis, connection: store, eventType: usage, keyPrefix: acme, hourlyRetention: 12h, " +
				"dailyRetention: 48h, lastUsedRetention: 0s}",
			wantPrefix: "acme", wantHourly: 12 * time.Hour, wantDaily: 48 * time.Hour,
		},
		{
			name:       "hourly buckets off",
			body:       "{kind: redis, connection: store, eventType: usage, hourlyBuckets: false}",
			wantPrefix: redisexporter.DefaultKeyPrefix, wantDaily: 30 * 24 * time.Hour, wantLast: 365 * 24 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(
				t,
				redisConnections+"exporters:\n  e: "+tt.body+"\n",
				map[string]string{envPass: "s3cret-pass"},
			)

			built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			got, ok := built[0].Inner.Unseal().(*redisexporter.Exporter)
			require.True(t, ok)

			assert.Equal(t, tt.wantPrefix, got.KeyPrefix)
			assert.Equal(t, tt.wantHourly, got.HourlyRetention)
			assert.Equal(t, tt.wantDaily, got.DailyRetention)
			assert.Equal(t, tt.wantLast, got.LastUsedRetention)
			assert.Equal(t, events.EventTypeUsage, built[0].EventType)
			assert.Equal(t, bootstrap.ExporterRedis, built[0].Kind)
			assert.Same(t, got, built[0].Closer)
			assert.NotNil(t, built[0].Usage, "the kind serves the usage read routes")
		})
	}
}

func TestBuilder_RedisExporter_Errors(t *testing.T) {
	t.Parallel()

	conns := func() map[string]bootstrap.Connection {
		cfg, _ := parseDoc(t, redisConnections+"exporters:\n  e: {kind: log}\n", map[string]string{envPass: "x"})

		return cfg.Connections
	}

	tests := []struct {
		name    string
		wantErr error
		exp     bootstrap.Exporter
	}{
		{
			name:    "the feature event type",
			wantErr: events.ErrInvalidSettings,
			exp: bootstrap.Exporter{
				Kind:       bootstrap.ExporterRedis,
				Connection: connStore,
				EventType:  events.EventTypeFeature,
			},
		},
		{
			name:    "an unknown connection",
			wantErr: events.ErrUnknownConnection,
			exp: bootstrap.Exporter{
				Kind:       bootstrap.ExporterRedis,
				Connection: "nope",
				EventType:  events.EventTypeUsage,
			},
		},
		{
			name:    "a connection of another type",
			wantErr: events.ErrWrongConnectionKind,
			exp: bootstrap.Exporter{
				Kind:       bootstrap.ExporterRedis,
				Connection: "other",
				EventType:  events.EventTypeUsage,
			},
		},
		{
			name: "both bucket kinds off", wantErr: events.ErrInvalidSettings,
			exp: bootstrap.Exporter{
				Kind: bootstrap.ExporterRedis, Connection: connStore, EventType: events.EventTypeUsage,
				HourlyBuckets: new(false), DailyBuckets: new(false),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			specs := events.Specs{Connections: conns(), Exporters: map[string]bootstrap.Exporter{"e": tt.exp}}

			_, err := events.Builder{Secrets: bootstrap.LoadOptions{
				LookupEnv: func(string) (string, bool) { return "x", true },
			}}.Exporters(t.Context(), specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestBuilder_RedisExporter_Identity(t *testing.T) {
	t.Parallel()

	build := func(prefix, pass string) string {
		cfg, opts := parseDoc(t, redisConnections+
			"exporters:\n  e: {kind: redis, connection: store, eventType: usage, keyPrefix: "+prefix+"}\n",
			map[string]string{envPass: pass})

		built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		return built[0].Identity
	}

	same := build("a", "one")
	assert.Equal(t, same, build("a", "one"), "the same entry is the same exporter")
	assert.NotEqual(t, same, build("b", "one"), "another prefix is another exporter")
	assert.NotEqual(t, same, build("a", "two"), "a rotated password rebuilds the exporter")
}

// Building never dials; the flush fails with the class of the failure, with no address and no secret in it.
func TestBuilder_RedisExporter_UnreachableStore(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, redisConnections+"exporters:\n  e: {kind: redis, connection: store, eventType: usage}\n",
		map[string]string{envPass: "s3cret-pass-value"})

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err, "a store that is down does not stop the build")

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	used := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	record := exporter.NewUsageEvent("s", "f", 1, used, used, used)

	err = built[0].Config.Exporter.Export(context.Background(), []exporter.ExportableEvent{record})
	require.ErrorIs(t, err, redisexporter.ErrUnavailable)
	assert.NotContains(t, err.Error(), "127.0.0.1")
	assert.NotContains(t, err.Error(), "s3cret-pass-value")
}

// The client dials with the password that the identity was built from, not with a second read of the secret: the source
// is read once at build time and not again when the first flush makes the client.
func TestBuilder_RedisExporter_ReadsPasswordOnce(t *testing.T) {
	t.Parallel()

	var reads atomic.Int64

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name != envPass {
				return "", false
			}

			return "pass-" + strconv.FormatInt(reads.Add(1), 10), true
		},
		ReadFile: func(string) ([]byte, error) { return nil, os.ErrNotExist },
	}

	cfg, err := bootstrap.Parse([]byte(redisConnections+
		"exporters:\n  e: {kind: redis, connection: store, eventType: usage}\n"), nil, opts)
	require.NoError(t, err)

	reads.Store(0)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	require.EqualValues(t, 1, reads.Load(), "the build reads the password once")

	used := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	err = built[0].Config.Exporter.Export(t.Context(),
		[]exporter.ExportableEvent{exporter.NewUsageEvent("s", "f", 1, used, used, used)})
	require.Error(t, err, "nothing listens on the address")

	assert.EqualValues(t, 1, reads.Load(), "the client is made from the password of the build")
}
