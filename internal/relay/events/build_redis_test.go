package events_test

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/respfake"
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

			got, ok := built[0].Inner.Reveal().(*redisexporter.Exporter)
			require.True(t, ok)

			assert.Equal(t, tt.wantPrefix, got.KeyPrefix)
			assert.Equal(t, tt.wantHourly, got.HourlyRetention)
			assert.Equal(t, tt.wantDaily, got.DailyRetention)
			assert.Equal(t, tt.wantLast, got.LastUsedRetention)
			assert.Equal(t, events.EventTypeUsage, built[0].EventType)
			assert.Equal(t, bootstrap.ExporterRedis, built[0].Kind)
			assert.Same(t, got, built[0].Closer)
			assert.NotNil(t, built[0].Usage, "the kind serves the usage read routes")
			require.NotNil(t, built[0].ReadOnly, "the kind tells its read-only state")
			assert.False(t, built[0].ReadOnly())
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
				LookupEnv:          func(string) (string, bool) { return "x", true },
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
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
	record := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     "s",
		Key:         "f",
		Count:       1,
		LastUsed:    used,
		WindowStart: used,
		WindowEnd:   used,
	})

	err = built[0].Config.Exporter.Export(context.Background(), []exporter.ExportableEvent{record})
	require.ErrorIs(t, err, redisexporter.ErrUnavailable)
	assert.NotContains(t, err.Error(), "127.0.0.1")
	assert.NotContains(t, err.Error(), "s3cret-pass-value")
}

// The build reads the password once, for the identity. Every connection of the exporter and of its reader logs in with
// the secret as it reads when the connection is made: a password rotated before the first connection reaches the
// server, as one rotated before a reconnect does.
func TestBuilder_RedisExporter_EveryConnectionReadsThePassword(t *testing.T) {
	t.Parallel()

	var (
		reads   atomic.Int64
		current atomic.Value
	)

	current.Store("pass-A")

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name != envPass {
				return "", false
			}

			reads.Add(1)

			value, _ := current.Load().(string)

			return value, true
		},
		ReadFile:           func(string) ([]byte, error) { return nil, os.ErrNotExist },
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+OK\r\n")
	doc := "version: 2\nconnections:\n  store: {type: redis, addresses: [\"" + srv.Addr + "\"], password: {fromEnv: " +
		envPass + "}}\nexporters:\n  e: {kind: redis, connection: store, eventType: usage}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	reads.Store(0)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	require.EqualValues(t, 1, reads.Load(), "the build reads the password once, for the identity")

	export := func() {
		used := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
		// the fake answers every command with +OK, which the exporter may reject: only the login is looked at
		testhelpers.LogError(t, built[0].Config.Exporter.Export(t.Context(),
			[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
				FlagSet:     "s",
				Key:         "f",
				Count:       1,
				LastUsed:    used,
				WindowStart: used,
				WindowEnd:   used,
			})}))
	}

	// the secret and the server change between the build and the first connection
	current.Store(secondPassword())
	export()

	firstConns := srv.Passwords()
	require.NotEmpty(t, firstConns, "the first connection logs in")

	for _, got := range firstConns {
		assert.Equal(t, secondPassword(), got, "every initial connection logs in with the current secret")
	}

	current.Store(thirdPassword())
	srv.DropConnections()

	// The client never resends (see redisExporter), so a flush that finds its pooled connection dead before the client
	// has seen the close fails and is remembered; the connection is made again by the next flush, as the manager
	// flushes again. Flush until the server has seen the new login: that is the event, not the end of one call.
	require.Eventually(t, func() bool {
		export()

		return len(srv.Passwords()) > len(firstConns)
	}, 10*time.Second, 10*time.Millisecond, "reconnect dials with the rotated secret")

	afterDrop := srv.Passwords()[len(firstConns):]

	for _, got := range afterDrop {
		assert.Equal(t, thirdPassword(), got, "a new connection reads the secret again")
	}

	store, closer, err := built[0].Usage.Open(t.Context())
	require.NoError(t, err, "the reader logs in with the secret of its time, not the one of the build")
	require.NotNil(t, store)
	require.NoError(t, closer.Close())

	readerConns := srv.Passwords()[len(firstConns)+len(afterDrop):]
	assert.Equal(t, []string{thirdPassword()}, readerConns, "the reader opens its own connection")
}

// A password that cannot be read stops the build with the unresolved-secret error and the name of the setting, and
// nothing of the secret.
func TestBuilder_RedisExporter_UnresolvedPassword(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		connection  string
		wantSetting string
	}{
		{
			name:        "server password",
			connection:  `{type: redis, addresses: ["127.0.0.1:1"], password: {fromEnv: PW}}`,
			wantSetting: "connection.password: ",
		},
		{
			name:        "sentinel password",
			connection:  `{type: redis, sentinel: {masterName: m, addresses: ["127.0.0.1:2"], password: {fromEnv: PW}}}`,
			wantSetting: "connection.sentinel.password: ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var present atomic.Bool

			present.Store(true)

			opts := bootstrap.LoadOptions{
				LookupEnv: func(name string) (string, bool) {
					if name != "PW" || !present.Load() {
						return "", false
					}

					return "s3cret-value", true
				},
				ReadFile:           func(string) ([]byte, error) { return nil, os.ErrNotExist },
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}

			cfg, err := bootstrap.Parse([]byte("version: 2\nconnections:\n  store: "+tt.connection+"\n"+
				"exporters:\n  e: {kind: redis, connection: store, eventType: usage}\n"), nil, opts)
			require.NoError(t, err)

			present.Store(false)

			_, err = events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.ErrorIs(t, err, events.ErrUnresolvedSecret)
			require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
			assert.NotContains(t, err.Error(), "s3cret-value")

			// the text is the one of the resolver behind the name of the setting, as the build wrote it before the
			// passwords were read together
			redisConn := cfg.Connections["store"].Redis
			secret := redisConn.Password

			if redisConn.Sentinel.IsSet() {
				secret = redisConn.Sentinel.Password
			}

			_, want := secret.Resolve(opts)
			require.Error(t, want)
			assert.EqualError(t, err,
				`exporters[0] "e": `+events.ErrUnresolvedSecret.Error()+": "+tt.wantSetting+want.Error())
		})
	}
}

func TestBuilder_RedisExporter_ClusterUnwrapsClient(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, `version: 2
connections:
  store: {type: redis, addresses: ["127.0.0.1:1"], cluster: true}
exporters:
  e: {kind: redis, connection: store, eventType: usage}
`, nil)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	exp, ok := built[0].Inner.Reveal().(*redisexporter.Exporter)
	require.True(t, ok)

	client, err := exp.Dial()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	_, isCluster := client.(*redis.ClusterClient)
	assert.True(t, isCluster, "cluster-mode relay exporter returns *redis.ClusterClient so Probe pins one primary")
}

func secondPassword() string {
	return testsecret.Decode("cGFzcy1C")
}

func thirdPassword() string {
	return testsecret.Decode("cGFzcy1D")
}

// The client of a redis exporter never sends a transaction again: an unset maxRetries and -1 build a client with no
// retries (a single server, sentinels and a cluster), and every other value is refused with its key. The client is the
// one of the library, which the exporter accepts (no wrapper type).
func TestBuilder_RedisExporter_NoRetries(t *testing.T) {
	t.Parallel()

	const sentinel = `sentinel: {masterName: m, addresses: ["127.0.0.1:2"]}`

	tests := []struct {
		name        string
		conn        string
		wantRefused bool
		wantCluster bool
	}{
		{name: "unset", conn: `addresses: ["127.0.0.1:1"]`},
		{name: "off", conn: `addresses: ["127.0.0.1:1"], maxRetries: -1`},
		{name: "default of go-redis", conn: `addresses: ["127.0.0.1:1"], maxRetries: 0`, wantRefused: true},
		{name: "retries", conn: `addresses: ["127.0.0.1:1"], maxRetries: 2`, wantRefused: true},
		{name: "cluster unset", conn: `addresses: ["127.0.0.1:1"], cluster: true`, wantCluster: true},
		{name: "cluster retries", conn: `addresses: ["127.0.0.1:1"], cluster: true, maxRetries: 3`, wantRefused: true},
		{name: "sentinel unset", conn: sentinel},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, "version: 2\nconnections:\n  store: {type: redis, "+tt.conn+"}\n"+
				"exporters:\n  e: {kind: redis, connection: store, eventType: usage}\n", nil)

			built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			if tt.wantRefused {
				require.ErrorIs(t, err, events.ErrInvalidSettings)
				require.ErrorContains(t, err, "connection.maxRetries")

				return
			}

			require.NoError(t, err)
			require.Len(t, built, 1)

			t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

			exp, ok := built[0].Inner.Reveal().(*redisexporter.Exporter)
			require.True(t, ok)

			client, err := exp.Dial()
			require.NoError(t, err)

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			switch typed := client.(type) {
			case *redis.Client:
				assert.False(t, tt.wantCluster)
				assert.Equal(t, 0, typed.Options().MaxRetries)
			case *redis.ClusterClient:
				assert.True(t, tt.wantCluster)
				assert.LessOrEqual(t, typed.Options().MaxRetries, 0)
			default:
				assert.Failf(t, "unsupported client", "%T", client)
			}
		})
	}
}
