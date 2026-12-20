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
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	envMongoURI     = "USAGE_MONGO_URI"
	unreachableHost = "127.0.0.1"
	mongoUser       = "usr"
	connDB          = "conndb7"
)

const mongoConnections = `version: 2
connections:
  db: {type: mongodb, uri: {fromEnv: ` + envMongoURI + `}, database: conndb7, timeouts: {request: 1s}}
  valkeyconn: {type: valkey, addresses: ["127.0.0.1:2"]}
`

func TestBuilder_MongoExporter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		body       string
		wantPrefix string
		wantHourly time.Duration
		wantDaily  time.Duration
		wantLast   time.Duration
		wantTO     time.Duration
	}{
		{
			name:       "mongodb defaults",
			body:       "{kind: mongodb, connection: db, eventType: usage}",
			wantPrefix: mongoexporter.DefaultKeyPrefix, wantHourly: 7 * 24 * time.Hour,
			wantDaily: 30 * 24 * time.Hour, wantLast: 365 * 24 * time.Hour, wantTO: time.Second,
		},
		{
			name: "mongodb every setting",
			body: "{kind: mongodb, connection: db, eventType: usage, keyPrefix: acme_mongo, database: other, " +
				"hourlyRetention: 12h, dailyRetention: 48h, lastUsedRetention: 0s}",
			wantPrefix: "acme_mongo", wantHourly: 12 * time.Hour, wantDaily: 48 * time.Hour, wantTO: time.Second,
		},
		{
			name:       "mongodb hourly buckets off",
			body:       "{kind: mongodb, connection: db, eventType: usage, hourlyBuckets: false}",
			wantPrefix: mongoexporter.DefaultKeyPrefix, wantDaily: 30 * 24 * time.Hour,
			wantLast: 365 * 24 * time.Hour, wantTO: time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, mongoConnections+"exporters:\n  e: "+tt.body+"\n",
				map[string]string{envMongoURI: mongoURI()})

			built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			got, ok := built[0].Inner.Reveal().(*mongoexporter.Exporter)
			require.True(t, ok)

			assert.Equal(t, tt.wantPrefix, got.KeyPrefix)
			assert.Equal(t, tt.wantHourly, got.HourlyRetention)
			assert.Equal(t, tt.wantDaily, got.DailyRetention)
			assert.Equal(t, tt.wantLast, got.LastUsedRetention)
			assert.Equal(t, tt.wantTO, got.Timeout)
			assert.Equal(t, events.EventTypeUsage, built[0].EventType)
			assert.Equal(t, bootstrap.ExporterMongoDB, built[0].Kind)
			assert.Same(t, got, built[0].Closer)
			assert.NotNil(t, built[0].Usage, "the entry reads what it writes")
		})
	}
}

func TestBuilder_MongoExporter_Errors(t *testing.T) {
	t.Parallel()

	conns := func() map[string]bootstrap.Connection {
		cfg, _ := parseDoc(
			t,
			mongoConnections+"exporters:\n  e: {kind: log}\n",
			map[string]string{envMongoURI: mongoURI()},
		)

		return cfg.Connections
	}

	usageExp := func(change func(*bootstrap.Exporter)) bootstrap.Exporter {
		exp := bootstrap.Exporter{Kind: bootstrap.ExporterMongoDB, Connection: "db", EventType: events.EventTypeUsage}
		change(&exp)

		return exp
	}

	tests := []struct {
		name    string
		wantErr error
		exp     bootstrap.Exporter
	}{
		{name: "feature event type", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.EventType = events.EventTypeFeature })},
		{name: "unknown connection", wantErr: events.ErrUnknownConnection,
			exp: usageExp(func(e *bootstrap.Exporter) { e.Connection = "absent" })},
		{name: "connection of another type", wantErr: events.ErrWrongConnectionKind,
			exp: usageExp(func(e *bootstrap.Exporter) { e.Connection = "valkeyconn" })},
		{name: "mongodb both bucket kinds off", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.HourlyBuckets, e.DailyBuckets = new(false), new(false) })},
		{name: "a key prefix that is too long", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.KeyPrefix = strings.Repeat("x", 184) })},
		{name: "a key prefix with a dot", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.KeyPrefix = "a.b" })},
		{name: "a database that is no name", wantErr: events.ErrInvalidSettings,
			exp: usageExp(func(e *bootstrap.Exporter) { e.Database = "a b" })},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			specs := events.Specs{Connections: conns(), Exporters: map[string]bootstrap.Exporter{"e": tt.exp}}

			_, err := events.Builder{Secrets: bootstrap.LoadOptions{
				LookupEnv:          func(string) (string, bool) { return mongoURI(), true },
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}}.Exporters(t.Context(), specs)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestBuilder_MongoExporter_Identity(t *testing.T) {
	t.Parallel()

	build := func(prefix, uri string) string {
		cfg, opts := parseDoc(t, mongoConnections+
			"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage, keyPrefix: "+prefix+"}\n",
			map[string]string{envMongoURI: uri})

		built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		return built[0].Identity
	}

	same := build("a", mongoURI())
	assert.Equal(t, same, build("a", mongoURI()), "the same entry is the same exporter")
	assert.NotEqual(t, same, build("b", mongoURI()), "another prefix is another exporter")
	assert.NotEqual(t, same, build("a", mongoURI()+"&appName=x"), "a rotated URI rebuilds the exporter")
}

// Building never dials; the flush fails with the class of the failure, with no address and no secret in it.
func TestBuilder_MongoExporter_UnreachableDatabase(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, mongoConnections+
		"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n", map[string]string{envMongoURI: mongoURI()})

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err, "a database that is down does not stop the build")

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
	// the driver gives up on the server after the request timeout, as the flush does: either one ends it first, and
	// both are an unavailable server
	require.ErrorIs(t, err, store.ErrUnavailable)
	require.NotErrorIs(t, err, context.DeadlineExceeded)

	for _, secret := range []string{unreachableHost, mongoPassword(), mongoUser, "conndb7"} {
		assert.NotContains(t, err.Error(), secret)
	}
}

// A URI the driver cannot parse fails the first flush, with a fixed text and not the URI.
func TestBuilder_MongoExporter_BadURI(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, mongoConnections+
		"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n",
		map[string]string{envMongoURI: "mongodb://usr:" + mongoPassword() + "@h:notaport/"})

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
	assert.NotContains(t, err.Error(), mongoPassword())
}

// The client dials the URI that the identity was built from, not a second read of the secret: a URI that changes
// between the build and the first flush does not move the writes to another database.
func TestBuilder_MongoExporter_DialsBuildTimeURI(t *testing.T) {
	t.Parallel()

	lc := net.ListenConfig{}

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	var current atomic.Pointer[string]

	buildURI := "mongodb://" + listener.Addr().String() + "/?directConnection=true&serverSelectionTimeoutMS=2000"
	current.Store(&buildURI)

	opts := bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name != envMongoURI {
				return "", false
			}

			return *current.Load(), true
		},
		ReadFile:           func(string) ([]byte, error) { return nil, os.ErrNotExist },
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(mongoConnections+
		"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n"), nil, opts)
	require.NoError(t, err)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	// the secret now names another server, which nothing listens on
	later := mongoURI()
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
		require.NoError(t, ctx.Err(), "the client did not dial the URI of the build")
	}
}

// A URI with an unacknowledged write concern (w=0) fails the first flush with a fixed text: the driver would answer a
// bulk that the server refused with no error. Other write concerns pass (they reach the unreachable server here).
func TestBuilder_MongoExporter_WriteConcern(t *testing.T) {
	t.Parallel()

	base := "mongodb://usr:" + mongoPassword() + "@127.0.0.1:1/?connectTimeoutMS=200&serverSelectionTimeoutMS=300"

	tests := []struct {
		wantErr error
		name    string
		query   string
	}{
		{name: "w=0 is refused", query: "&w=0", wantErr: mongoexporter.ErrUnacknowledged},
		{
			name:    "w=0 with journal false is refused",
			query:   "&w=0&journal=false",
			wantErr: mongoexporter.ErrUnacknowledged,
		},
		{name: "w=1 passes", query: "&w=1", wantErr: store.ErrUnavailable},
		{name: "majority with journaling passes", query: "&w=majority&journal=true", wantErr: store.ErrUnavailable},
		{name: "no write concern passes", query: "", wantErr: store.ErrUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, mongoConnections+
				"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n",
				map[string]string{envMongoURI: base + tt.query})

			built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err, "the URI is not read at the build")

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
			require.ErrorIs(t, err, tt.wantErr)

			for _, secret := range []string{unreachableHost, mongoPassword(), mongoUser, connDB} {
				assert.NotContains(t, err.Error(), secret)
			}
		})
	}
}

func mongoPassword() string {
	return testsecret.Decode("czNjcmV0LW1vbmdvLXBhc3M=")
}

func mongoURI() string {
	return "mongodb://usr:" + mongoPassword() + "@127.0.0.1:1/?connectTimeoutMS=200"
}
