//go:build docker

package events_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

const mongoWireBound = 90 * time.Second

// mongoWireEntry is the one usage exporter of the entry tests.
const mongoWireEntry = "exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n"

// mongoWireConnections is [mongoConnections] with a request timeout that a first flush on a fresh server survives: the
// first flush connects, makes the indexes and writes, and a loaded runner took longer than the 1 s of the unit
// connections (the failed export said "context deadline exceeded" at the first write). Those tests pin the close and
// the wiring, not the request timeout (TestBuilder_MongoUsageReader_ReadTimeout pins that one).
const mongoWireConnections = `version: 2
connections:
  db: {type: mongodb, uri: {fromEnv: ` + envMongoURI + `}, database: conndb7, timeouts: {request: 60s}}
`

// relayAppName is the application name that the relay gives every client it makes to a mongodb server.
const relayAppName = "semaphore"

// The exporter that the relay builds from a mongodb entry writes through the client of the connection, into the
// database of the entry when it names one and into the one of the connection when it does not, and its close
// disconnects the client.
func TestBuilder_MongoExporter_Real(t *testing.T) {
	t.Parallel()

	uri, admin := startMongoWire(t)

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	cfg, opts := parseDoc(t, mongoWireConnections+`exporters:
  one: {kind: mongodb, connection: db, eventType: usage, keyPrefix: wired}
  two: {kind: mongodb, connection: db, eventType: usage, keyPrefix: wired, database: entrydb7}
`, map[string]string{envMongoURI: uri})

	built, err := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 2)

	//idioms:allow wallclock: usage event timestamp must fall within real retention window
	used := time.Now().UTC().Add(-time.Minute)

	for _, def := range built {
		require.NoError(t, def.Config.Exporter.Export(ctx,
			[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
				FlagSet:     "s",
				Key:         def.Name,
				Count:       3,
				LastUsed:    used,
				WindowStart: used,
				WindowEnd:   used,
			})}))
		require.NoError(t, def.Closer.Close())
	}

	for _, database := range []string{"conndb7", "entrydb7"} {
		n, countErr := admin.Database(database).Collection("wired_buckets").CountDocuments(ctx, bson.D{})
		require.NoError(t, countErr)
		assert.Equal(t, int64(2), n, "an hourly and a daily bucket in %s", database)
	}
}

// startMongoWire starts a mongo container and an admin client of the test, each under a bound of its own: the start of
// a container on a loaded runner must not use up the time of the phases that follow it.
func startMongoWire(t *testing.T, customize ...testcontainers.ContainerCustomizer) (string, *mongo.Client) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	ctr, err := mongodb.Run(ctx, "mongo:9", customize...)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", mongoWireBound)

	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)

	admin, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = admin.Disconnect(context.WithoutCancel(t.Context())) })

	return uri, admin
}

// clientConnections is the number of connections that the server holds for the clients that named themselves appName,
// idle ones included. The relay names its clients; the admin client of the test does not, so its pool and the monitor
// connections that the driver opens late (they moved a count of all connections) cannot move this one.
func clientConnections(ctx context.Context, admin *mongo.Client, appName string) (int, error) {
	cursor, err := admin.Database("admin").Aggregate(ctx, mongo.Pipeline{
		{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleConnections", Value: true}}}},
		{{Key: "$match", Value: bson.D{{Key: "clientMetadata.application.name", Value: appName}}}},
		{{Key: "$count", Value: "n"}},
	})
	if err != nil {
		return 0, fmt.Errorf("current op: %w", err)
	}

	var counted []struct {
		N int `bson:"n"`
	}

	err = cursor.All(ctx, &counted)
	if err != nil {
		return 0, fmt.Errorf("current op cursor: %w", err)
	}

	if len(counted) == 0 {
		return 0, nil
	}

	return counted[0].N, nil
}

// requireConnectionsGone waits for the server to notice the closed connections of the relay clients: the count only
// goes down. A failure carries the last count and the last error.
func requireConnectionsGone(t *testing.T, admin *mongo.Client, what string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		now, err := clientConnections(ctx, admin, relayAppName)
		assert.NoError(c, err)
		assert.Zero(c, now, what)
	}, mongoWireBound, 100*time.Millisecond)
}

// The closer of a built mongodb exporter disconnects its client: the server holds no connection of the client
// after the close, counted by the application name of the client.
func TestBuilder_MongoExporter_CloseDisconnectsTheClient(t *testing.T) {
	t.Parallel()

	uri, admin := startMongoWire(t)

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	cfg, opts := parseDoc(t, mongoWireConnections+mongoWireEntry,
		map[string]string{envMongoURI: uri})

	built, err := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, built[0].Closer, "the entry has something to close at shutdown")

	//idioms:allow wallclock: usage event timestamp must fall within real retention window
	used := time.Now().UTC().Add(-time.Minute)
	require.NoError(t, built[0].Config.Exporter.Export(ctx,
		[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     "s",
			Key:         "f",
			Count:       1,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used,
		})}))

	during, err := clientConnections(ctx, admin, relayAppName)
	require.NoError(t, err)
	require.Positive(t, during, "the exporter holds connections while it is open")

	require.NoError(t, built[0].Closer.Close())

	// the server notices a closed connection a moment later: the count only goes down
	requireConnectionsGone(t, admin, "the server still holds the connections of a closed exporter")
}

// The reader of a built mongodb exporter makes a client of its own when the first read comes, reads what the exporter
// wrote, and its closer disconnects that client: the server holds no connection of that client
// after the close, counted by its application name.
func TestBuilder_MongoUsageReader_CloseDisconnectsTheClient(t *testing.T) {
	t.Parallel()

	uri, admin := startMongoWire(t)

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	cfg, opts := parseDoc(t, mongoWireConnections+mongoWireEntry,
		map[string]string{envMongoURI: uri})

	built, err := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, built[0].Usage)

	// the exporter of the entry is not under test: its client goes first, so that the reader's is the only one left
	require.NoError(t, built[0].Closer.Close())
	requireConnectionsGone(t, admin, "the server still holds the connections of the exporter")

	reader, closer, err := built[0].Usage.Open(ctx)
	require.NoError(t, err)
	require.NotNil(t, closer)

	_, err = reader.LastUsed(ctx, "s", nil)
	require.NoError(t, err, "a database with no collection reads as empty")

	during, err := clientConnections(ctx, admin, relayAppName)
	require.NoError(t, err)
	require.Positive(t, during, "the reader holds connections while it is open")

	require.NoError(t, closer.Close())

	requireConnectionsGone(t, admin, "the server still holds the connections of a closed reader")
}

// failPoint blocks the next find on the server for the time given, so that a read has something to wait for that no
// client timing can race: it is how the test makes a read exceed its bound. The server runs with enableTestCommands.
func failPoint(ctx context.Context, admin *mongo.Client, block time.Duration) error {
	err := admin.Database("admin").RunCommand(ctx, bson.D{
		{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
		{Key: "data", Value: bson.D{
			{Key: "failCommands", Value: bson.A{"find"}},
			{Key: "blockConnection", Value: true},
			{Key: "blockTimeMS", Value: block.Milliseconds()},
		}},
	}).Err()
	if err != nil {
		return fmt.Errorf("fail point: %w", err)
	}

	return nil
}

// The request timeout of the connection bounds every read of the usage reader that the relay builds: a find that the
// server holds for longer ends with the deadline class (and the read after it, without the hold, works), while a
// connection with no request timeout reads with the default bound and the same hold succeeds. A reader without the
// bound would wait for the hold and succeed in the first case.
func TestBuilder_MongoUsageReader_ReadTimeout(t *testing.T) {
	t.Parallel()

	// The request timeout of a connection is the one setting that bounds every operation of the client, the open (connect
	// and ping of a fresh client) included, so the short row needs a timeout that a cold open fits in on a slow runner:
	// 3s is two orders above the tens of milliseconds of a local connect and ping, and still far below the hold of the
	// row, which the read must not wait for. The default row holds the find for less than the default bound.
	const (
		shortHold   = 10 * time.Second
		defaultHold = 1500 * time.Millisecond
	)

	uri, admin := startMongoWire(t, testcontainers.WithCmd("mongod", "--setParameter", "enableTestCommands=1"))

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	tests := []struct {
		name        string
		timeouts    string
		hold        time.Duration
		wantTimeout bool
	}{
		{name: "a short request timeout", timeouts: ", timeouts: {request: 3s}", hold: shortHold, wantTimeout: true},
		{name: "the default request timeout", hold: defaultHold},
	}

	for _, tt := range tests {
		cfg, opts := parseDoc(t, `version: 2
connections:
  db: {type: mongodb, uri: {fromEnv: `+envMongoURI+`}, database: readtimeout`+tt.timeouts+`}
exporters:
  e: {kind: mongodb, connection: db, eventType: usage}
`, map[string]string{envMongoURI: uri})

		built, buildErr := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
		require.NoError(t, buildErr, tt.name)
		require.NotNil(t, built[0].Usage, tt.name)
		t.Cleanup(func() {
			if built[0].Closer != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = built[0].Closer.Close()
			}
		})

		reader, closer, openErr := built[0].Usage.Open(ctx)
		require.NoError(t, openErr, tt.name)

		require.NoError(t, failPoint(ctx, admin, tt.hold), tt.name)

		//idioms:allow wallclock: measures real wall-clock elapsed duration
		began := time.Now()
		_, readErr := reader.LastUsed(ctx, "s", nil)
		elapsed := time.Since(began)

		if tt.wantTimeout {
			require.Less(
				t,
				elapsed,
				tt.hold/2,
				"%s: the read returned at its bound, not at the end of the hold",
				tt.name,
			)

			require.ErrorIs(
				t,
				readErr,
				context.DeadlineExceeded,
				"%s: the read waited for the hold of the server",
				tt.name,
			)
		} else {
			require.NoError(t, readErr, "%s: the default bound is far above the hold", tt.name)
		}

		// Second read before Close: Close disconnects the reader's client.
		_, again := reader.LastUsed(ctx, "s", nil)
		require.NoError(t, again, "%s: the read after the hold works", tt.name)

		// Close returns quickly (~bgRead timeout); container teardown later still waits on mongod's blockTimeMS hold.
		//idioms:allow wallclock: measures real wall-clock elapsed duration
		closeStart := time.Now()

		require.NoError(t, closer.Close(), tt.name)

		if tt.wantTimeout {
			require.Less(t, time.Since(closeStart), tt.hold/2, "%s: closer.Close waited on the server hold", tt.name)
		}
	}
}

// A URI with w=0 makes the exporter refuse to write against a real server, and one with w=majority and journaling
// writes: the refusal is the rule of the exporter, not a limit of the server.
func TestBuilder_MongoExporter_WriteConcernReal(t *testing.T) {
	t.Parallel()

	startCtx, startCancel := context.WithTimeout(t.Context(), mongoWireBound)
	t.Cleanup(startCancel)

	ctr, err := mongodb.Run(startCtx, "mongo:9")
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", mongoWireBound)

	uri, err := ctr.ConnectionString(startCtx)
	require.NoError(t, err)

	tests := []struct {
		wantErr error
		name    string
		query   string
	}{
		{name: "w=0", query: "/?w=0", wantErr: mongoexporter.ErrUnacknowledged},
		{name: "majority with journaling", query: "/?w=majority&journal=true"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
			defer cancel()

			cfg, opts := parseDoc(
				t,
				mongoWireConnections+mongoWireEntry,
				map[string]string{envMongoURI: uri + tt.query},
			)

			built, buildErr := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
			require.NoError(t, buildErr)

			//idioms:allow wallclock: usage event timestamp must fall within real retention window
			used := time.Now().UTC().Add(-time.Minute)
			exportErr := built[0].Config.Exporter.Export(ctx,
				[]exporter.ExportableEvent{exporter.NewUsageEvent(&exporter.UsageEventParams{
					FlagSet:     "s",
					Key:         "f",
					Count:       1,
					LastUsed:    used,
					WindowStart: used,
					WindowEnd:   used,
				})})

			if tt.wantErr != nil {
				require.ErrorIs(t, exportErr, tt.wantErr)
			} else {
				require.NoError(t, exportErr)
			}

			require.NoError(t, built[0].Closer.Close())
		})
	}
}
