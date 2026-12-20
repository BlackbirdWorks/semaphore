package events_test

import (
	"context"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	envPGURI = "USAGE_PG_URI"
)

const postgresConnections = `version: 2
connections:
  db: {type: postgresql, uri: {fromEnv: ` + envPGURI + `}, client: {maxConns: 2}}
  valkeyconn: {type: valkey, addresses: ["127.0.0.1:2"]}
`

func TestBuilder_PostgresExporter(t *testing.T) {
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
			name:       "pg defaults",
			body:       "{kind: postgresql, connection: db, eventType: usage}",
			wantPrefix: postgresexporter.DefaultTablePrefix, wantHourly: 7 * 24 * time.Hour,
			wantDaily: 30 * 24 * time.Hour, wantLast: 365 * 24 * time.Hour,
		},
		{
			name: "pg every setting",
			body: "{kind: postgresql, connection: db, eventType: usage, tableName: acme_pg, hourlyRetention: 12h, " +
				"dailyRetention: 48h, lastUsedRetention: 0s}",
			wantPrefix: "acme_pg", wantHourly: 12 * time.Hour, wantDaily: 48 * time.Hour,
		},
		{
			name:       "pg hourly buckets off",
			body:       "{kind: postgresql, connection: db, eventType: usage, hourlyBuckets: false}",
			wantPrefix: postgresexporter.DefaultTablePrefix, wantDaily: 30 * 24 * time.Hour,
			wantLast: 365 * 24 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, postgresConnections+"exporters:\n  e: "+tt.body+"\n",
				map[string]string{envPGURI: pgURI()})

			built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			got, ok := built[0].Inner.Reveal().(*postgresexporter.Exporter)
			require.True(t, ok)

			assert.Equal(t, tt.wantPrefix, got.TablePrefix)
			assert.Equal(t, tt.wantHourly, got.HourlyRetention)
			assert.Equal(t, tt.wantDaily, got.DailyRetention)
			assert.Equal(t, tt.wantLast, got.LastUsedRetention)
			assert.Equal(t, events.EventTypeUsage, built[0].EventType)
			assert.Equal(t, bootstrap.ExporterPostgreSQL, built[0].Kind)
			assert.Same(t, got, built[0].Closer)
			assert.NotNil(t, built[0].Usage, "the entry reads what it writes")
		})
	}
}

func TestBuilder_PostgresExporter_Errors(t *testing.T) {
	t.Parallel()

	conns := func() map[string]bootstrap.Connection {
		cfg, _ := parseDoc(
			t,
			postgresConnections+"exporters:\n  e: {kind: log}\n",
			map[string]string{envPGURI: pgURI()},
		)

		return cfg.Connections
	}

	usageExp := func(change func(*bootstrap.Exporter)) bootstrap.Exporter {
		exp := bootstrap.Exporter{
			Kind:       bootstrap.ExporterPostgreSQL,
			Connection: "db",
			EventType:  events.EventTypeUsage,
		}
		change(&exp)

		return exp
	}

	tests := []struct {
		name    string
		wantErr error
		exp     bootstrap.Exporter
	}{
		{
			name: "pg feature event type", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.EventType = events.EventTypeFeature }),
		},
		{
			name: "pg unknown connection", wantErr: events.ErrUnknownConnection,
			exp: usageExp(func(e *bootstrap.Exporter) { e.Connection = "absent" }),
		},
		{
			name: "pg connection of another type", wantErr: events.ErrWrongConnectionKind,
			exp: usageExp(func(e *bootstrap.Exporter) { e.Connection = "valkeyconn" }),
		},
		{
			name: "pg both bucket kinds off", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.HourlyBuckets, e.DailyBuckets = new(false), new(false) }),
		},
		{
			name: "a table name that is too long", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.TableName = strings.Repeat("x", 56) }),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			specs := events.Specs{Connections: conns(), Exporters: map[string]bootstrap.Exporter{"e": tt.exp}}

			_, err := events.Builder{Secrets: bootstrap.LoadOptions{
				LookupEnv:          func(string) (string, bool) { return pgURI(), true },
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}}.Exporters(t.Context(), specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestBuilder_PostgresExporter_Identity(t *testing.T) {
	t.Parallel()

	build := func(table, uri string) string {
		cfg, opts := parseDoc(t, postgresConnections+
			"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage, tableName: "+table+"}\n",
			map[string]string{envPGURI: uri})

		built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		return built[0].Identity
	}

	same := build("a", pgURI())
	assert.Equal(t, same, build("a", pgURI()), "the same entry is the same exporter")
	assert.NotEqual(t, same, build("b", pgURI()), "another table name is another exporter")
	assert.NotEqual(t, same, build("a", pgURI()+"&application_name=x"), "a rotated URI rebuilds the exporter")
}

// Building never dials; the flush fails with the class of the failure, with no address and no secret in it.
func TestBuilder_PostgresExporter_UnreachableDatabase(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, postgresConnections+
		"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage}\n", map[string]string{envPGURI: pgURI()})

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err, "a database that is down does not stop the build")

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

	err = built[0].Config.Exporter.Export(t.Context(), []exporter.ExportableEvent{record})
	require.ErrorIs(t, err, store.ErrUnavailable)

	for _, secret := range []string{"127.0.0.1", "s3cret-pg-pass", "usr", "dbname7"} {
		assert.NotContains(t, err.Error(), secret)
	}
}

// A URI the driver cannot parse fails the first flush, with a fixed text and not the URI.
func TestBuilder_PostgresExporter_BadURI(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, postgresConnections+
		"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage}\n",
		map[string]string{envPGURI: "postgres://usr:" + testsecret.Decode("czNjcmV0LXBnLXBhc3M=") + "@h:notaport/db"})

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	used := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	err = built[0].Config.Exporter.Export(t.Context(),
		[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         "f",
			Count:       1,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		})})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "s3cret-pg-pass")
}

// The request timeout of the connection (30s when it sets none) bounds the database calls of a flush.
func TestBuilder_PostgresExporter_Timeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		connection  string
		wantTimeout time.Duration
	}{
		{
			name:        "none (the default of the connection)",
			connection:  "{type: postgresql, uri: {fromEnv: " + envPGURI + "}}",
			wantTimeout: 30 * time.Second,
		},
		{
			name:        "the request timeout",
			connection:  "{type: postgresql, uri: {fromEnv: " + envPGURI + "}, timeouts: {request: 9s}}",
			wantTimeout: 9 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, "version: 2\nconnections:\n  db: "+tt.connection+"\n"+
				"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage}\n",
				map[string]string{envPGURI: pgURI()})

			built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)

			got, ok := built[0].Inner.Reveal().(*postgresexporter.Exporter)
			require.True(t, ok)
			assert.Equal(t, tt.wantTimeout, got.Timeout)
		})
	}
}

// The pool dials the URI that the identity was built from, not a second read of the secret: a URI that changes between
// the build and the first flush does not move the writes to another database.
func TestBuilder_PostgresExporter_DialsBuildTimeURI(t *testing.T) {
	t.Parallel()

	lc := net.ListenConfig{}

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	var current atomic.Pointer[string]

	buildURI := "postgres://usr:" + testsecret.Decode(
		"cHc=",
	) + "@" + listener.Addr().
		String() +
		"/db?sslmode=disable&connect_timeout=1"
	current.Store(&buildURI)

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name != envPGURI {
				return "", false
			}

			return *current.Load(), true
		},
		ReadFile:           func(string) ([]byte, error) { return nil, os.ErrNotExist },
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(postgresConnections+
		"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage}\n"), nil, opts)
	require.NoError(t, err)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	// the secret now names another database, which nothing listens on
	later := pgURI()
	current.Store(&later)

	accepted := make(chan struct{})

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr == nil {
			close(accepted)

			assert.NoError(t, conn.Close())
		}
	}()

	used := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	err = built[0].Config.Exporter.Export(t.Context(),
		[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         "f",
			Count:       1,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		})})
	require.Error(t, err, "the listener is not a database")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	select {
	case <-accepted:
	case <-ctx.Done():
		require.Fail(t, "the pool did not dial the URI of the build")
	}
}

// The reader dials the URI that the identity was built from as well: a URI that changes between the build and the
// first read does not move the reads to another database.
func TestBuilder_PostgresExporter_ReaderDialsBuildTimeURI(t *testing.T) {
	t.Parallel()

	lc := net.ListenConfig{}

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	var current atomic.Pointer[string]

	buildURI := "postgres://usr:" + testsecret.Decode(
		"cHc=",
	) + "@" + listener.Addr().
		String() +
		"/db?sslmode=disable&connect_timeout=1"
	current.Store(&buildURI)

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name != envPGURI {
				return "", false
			}

			return *current.Load(), true
		},
		ReadFile:           func(string) ([]byte, error) { return nil, os.ErrNotExist },
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(postgresConnections+
		"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage}\n"), nil, opts)
	require.NoError(t, err)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, built[0].Usage)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	// the secret now names another database, which nothing listens on
	later := pgURI()
	current.Store(&later)

	accepted := make(chan struct{})

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr == nil {
			close(accepted)

			assert.NoError(t, conn.Close())
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	_, _, err = built[0].Usage.Open(ctx)
	require.Error(t, err, "the listener is not a database")

	select {
	case <-accepted:
	case <-ctx.Done():
		require.Fail(t, "the reader did not dial the URI of the build")
	}
}

func pgURI() string {
	return "postgres://usr:" + testsecret.Decode(
		"czNjcmV0LXBnLXBhc3M=",
	) + "@127.0.0.1:1/dbname7?sslmode=disable&connect_timeout=1"
}
