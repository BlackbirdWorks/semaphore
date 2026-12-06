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

// The exporter that the relay builds from a mongodb entry writes through the client of the connection, into the
// database of the entry when it names one and into the one of the connection when it does not, and its close
// disconnects the client.
func TestBuilder_MongoExporter_Real(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	ctr, err := mongodb.Run(ctx, "mongo:9")
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", mongoWireBound)

	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)

	admin, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Disconnect(context.WithoutCancel(t.Context())) })

	cfg, opts := parseDoc(t, mongoConnections+`exporters:
  one: {kind: mongodb, connection: db, eventType: usage, keyPrefix: wired}
  two: {kind: mongodb, connection: db, eventType: usage, keyPrefix: wired, database: entrydb7}
`, map[string]string{envMongoURI: uri})

	built, err := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 2)

	used := time.Now().UTC().Add(-time.Minute)

	for _, def := range built {
		require.NoError(t, def.Config.Exporter.Export(ctx,
			[]exporter.ExportableEvent{exporter.NewUsageEvent("s", def.Name, 3, used, used, used)}))
		require.NoError(t, def.Closer.Close())
	}

	for _, database := range []string{"conndb7", "entrydb7"} {
		n, countErr := admin.Database(database).Collection("wired_buckets").CountDocuments(ctx, bson.D{})
		require.NoError(t, countErr)
		assert.Equal(t, int64(2), n, "an hourly and a daily bucket in %s", database)
	}
}

// serverConnections is the number of connections the server holds, counted by the server itself.
func serverConnections(ctx context.Context, admin *mongo.Client) (int32, error) {
	var status struct {
		Connections struct {
			Current int32 `bson:"current"`
		} `bson:"connections"`
	}

	err := admin.Database("admin").RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&status)
	if err != nil {
		return 0, fmt.Errorf("server status: %w", err)
	}

	return status.Connections.Current, nil
}

// The closer of a built mongodb exporter disconnects its client: the server holds fewer connections after the close
// than while the exporter wrote, back to what it held before the first flush.
func TestBuilder_MongoExporter_CloseDisconnectsTheClient(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), mongoWireBound)
	defer cancel()

	ctr, err := mongodb.Run(ctx, "mongo:9")
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", mongoWireBound)

	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)

	admin, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Disconnect(context.WithoutCancel(t.Context())) })

	cfg, opts := parseDoc(t, mongoConnections+"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n",
		map[string]string{envMongoURI: uri})

	built, err := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, built[0].Closer, "the entry has something to close at shutdown")

	before, err := serverConnections(ctx, admin)
	require.NoError(t, err)

	used := time.Now().UTC().Add(-time.Minute)
	require.NoError(t, built[0].Config.Exporter.Export(ctx,
		[]exporter.ExportableEvent{exporter.NewUsageEvent("s", "f", 1, used, used, used)}))

	during, err := serverConnections(ctx, admin)
	require.NoError(t, err)
	require.Greater(t, during, before, "the exporter holds connections while it is open")

	require.NoError(t, built[0].Closer.Close())

	// the server notices a closed connection a moment later: the count only goes down
	require.Eventually(t, func() bool {
		now, countErr := serverConnections(ctx, admin)

		return countErr == nil && now <= before
	}, mongoWireBound, 100*time.Millisecond, "the server still holds the connections of a closed exporter")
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
				mongoConnections+"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n",
				map[string]string{envMongoURI: uri + tt.query},
			)

			built, buildErr := events.Builder{Secrets: opts}.Exporters(ctx, events.SpecsFrom(cfg))
			require.NoError(t, buildErr)

			used := time.Now().UTC().Add(-time.Minute)
			exportErr := built[0].Config.Exporter.Export(ctx,
				[]exporter.ExportableEvent{exporter.NewUsageEvent("s", "f", 1, used, used, used)})

			if tt.wantErr != nil {
				require.ErrorIs(t, exportErr, tt.wantErr)
			} else {
				require.NoError(t, exportErr)
			}

			require.NoError(t, built[0].Closer.Close())
		})
	}
}
