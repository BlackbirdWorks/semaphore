//go:build docker

package events_test

import (
	"context"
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
