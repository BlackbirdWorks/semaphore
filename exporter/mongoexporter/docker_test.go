//go:build docker

package mongoexporter_test

import (
	"context"
	"fmt"
	"sync"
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
)

const (
	mongoImage = "mongo:9"
	bound      = 90 * time.Second
	dbName     = "usage"
	flagPlain  = "plain"
)

// startMongo starts a server and returns a client of it. The container is removed when the test ends.
func startMongo(t *testing.T) (*mongo.Client, string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	ctr, err := mongodb.Run(ctx, mongoImage)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", bound)

	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)

	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.WithoutCancel(t.Context())) })

	return client, uri
}

// newReal is an exporter on the server, with its own client.
func newReal(t *testing.T, uri string, clock *testClock) *mongoexporter.Exporter {
	t.Helper()

	return &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			client, err := mongo.Connect(options.Client().ApplyURI(uri))
			if err != nil {
				return nil, fmt.Errorf("connect: %w", err)
			}

			return mongoexporter.NewDatabase(client, dbName), nil
		},
		Now: clock.Now, KeyPrefix: "p", Timeout: bound,
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}
}

type bucketDoc struct {
	Exp   time.Time `bson:"exp"`
	Set   string    `bson:"s"`
	Res   string    `bson:"r"`
	Flag  string    `bson:"f"`
	Start int64     `bson:"b"`
	N     int64     `bson:"n"`
}

type lastDoc struct {
	Exp  *time.Time `bson:"exp"`
	Set  string     `bson:"s"`
	Flag string     `bson:"f"`
	At   int64      `bson:"at"`
}

func readAll[T any](t *testing.T, client *mongo.Client, collection string, filter any) []T {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	cur, err := client.Database(dbName).Collection(collection).Find(ctx, filter)
	require.NoError(t, err)

	var out []T
	require.NoError(t, cur.All(ctx, &out))

	return out
}

func indexSpecs(t *testing.T, client *mongo.Client, collection string) map[string]mongo.IndexSpecification {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	specs, err := client.Database(dbName).Collection(collection).Indexes().ListSpecifications(ctx)
	require.NoError(t, err)

	out := make(map[string]mongo.IndexSpecification, len(specs))
	for _, spec := range specs {
		out[spec.Name] = spec
	}

	return out
}

func TestExporter_Real_CountsAddAndLastNeverMovesBack(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)
	clock := newClock(now())
	exp := newReal(t, uri, clock)

	t.Cleanup(func() { _ = exp.Close() })

	keys := []string{flagPlain, "a.b", "$dollar", "é-\u65e5", "with\x00nul"}
	used := now().Add(-time.Minute)

	events := make([]exporter.ExportableEvent, 0, len(keys))
	for _, key := range keys {
		events = append(events, usageEvent("set.one", key, 2, used))
	}

	require.NoError(t, exp.Export(t.Context(), events))
	require.NoError(t, exp.Export(t.Context(), events))

	// an older last use never moves the last use back, and a newer one moves it forward
	older := now().Add(-time.Hour)
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("set.one", flagPlain, 1, older)}))

	buckets := readAll[bucketDoc](t, client, "p_buckets", bson.D{{Key: "r", Value: "h"}})
	require.Len(t, buckets, len(keys))

	for _, doc := range buckets {
		want := int64(4)
		if doc.Flag == flagPlain {
			want = 5
		}

		assert.Equal(t, want, doc.N, "counts add across flushes: %q", doc.Flag)
		assert.Equal(t, "set.one", doc.Set)
		assert.Equal(t, used.Truncate(time.Hour).Unix(), doc.Start, "hour start")
		assert.True(t, doc.Exp.After(now()), "exp is a date in the future")
	}

	last := readAll[lastDoc](t, client, "p_last", bson.D{})
	require.Len(t, last, len(keys))

	for _, doc := range last {
		assert.Equal(t, used.Unix(), doc.At, "never moves back: %q", doc.Flag)
		require.NotNil(t, doc.Exp)
	}

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("set.one", flagPlain, 1, now())}))

	after := readAll[lastDoc](t, client, "p_last", bson.D{{Key: "f", Value: flagPlain}})
	require.Len(t, after, 1)
	assert.Equal(t, now().Unix(), after[0].At)
}

func TestExporter_Real_Indexes(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)
	exp := newReal(t, uri, newClock(now()))

	t.Cleanup(func() { _ = exp.Close() })

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("s", "f", 1, now())}))

	for _, collection := range []string{"p_buckets", "p_last"} {
		specs := indexSpecs(t, client, collection)
		ttl, ok := specs["exp_ttl"]
		require.True(t, ok, collection)
		require.NotNil(t, ttl.ExpireAfterSeconds, collection)
		assert.Equal(t, int32(0), *ttl.ExpireAfterSeconds)
	}

	buckets := indexSpecs(t, client, "p_buckets")
	require.Contains(t, buckets, "s_r_b_f")
	require.NotNil(t, buckets["s_r_b_f"].Unique)
	assert.True(t, *buckets["s_r_b_f"].Unique)

	last := indexSpecs(t, client, "p_last")
	require.Contains(t, last, "s_f")
	require.NotNil(t, last["s_f"].Unique)
	assert.True(t, *last["s_f"].Unique)
	assert.Contains(t, last, "s_at_f")
}

// A dropped collection is made again by the next upsert without its indexes; the hourly check of the exporter puts
// them back.
func TestExporter_Real_DroppedCollectionRecovers(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)
	clock := newClock(now())
	exp := newReal(t, uri, clock)

	t.Cleanup(func() { _ = exp.Close() })

	events := []exporter.ExportableEvent{usageEvent("s", "f", 1, now().Add(-time.Second))}
	require.NoError(t, exp.Export(t.Context(), events))
	require.NoError(t, client.Database(dbName).Collection("p_buckets").Drop(t.Context()))
	require.NoError(t, exp.Export(t.Context(), events))
	assert.NotContains(
		t,
		indexSpecs(t, client, "p_buckets"),
		"s_r_b_f",
		"the upsert made the collection without its index",
	)

	clock.Advance(time.Hour)
	require.NoError(t, exp.Export(t.Context(), events))
	assert.Contains(t, indexSpecs(t, client, "p_buckets"), "s_r_b_f", "the check puts the index back")
}

// Two relays that flush the same new keys at once lose no count: a duplicate key of the race is retried.
func TestExporter_Real_ConcurrentExportersLoseNothing(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)

	const (
		exporters = 4
		flushes   = 15
		keys      = 20
	)

	events := make([]exporter.ExportableEvent, 0, keys)
	for i := range keys {
		events = append(events, usageEvent("s", string(rune('a'+i)), 1, now().Add(-time.Second)))
	}

	errs := make([]error, exporters)

	var wg sync.WaitGroup

	for i := range exporters {
		exp := newReal(t, uri, newClock(now()))
		t.Cleanup(func() { _ = exp.Close() })

		wg.Go(func() {
			for range flushes {
				err := exp.Export(t.Context(), events)
				if err != nil {
					errs[i] = err

					return
				}
			}
		})
	}

	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	for _, doc := range readAll[bucketDoc](t, client, "p_buckets", bson.D{}) {
		assert.Equal(t, int64(exporters*flushes), doc.N, "%q %q", doc.Res, doc.Flag)
	}

	assert.Len(t, readAll[bucketDoc](t, client, "p_buckets", bson.D{}), 2*keys)
}

// What the server does with a string that is not UTF-8, probed with the driver directly (the exporter leaves such a
// flag out, so that every reader of the collection can decode it): the upsert through a unique index works, and the
// string comes back as written.
func TestExporter_Real_ProbeInvalidUTF8(t *testing.T) {
	t.Parallel()

	client, _ := startMongo(t)
	coll := client.Database(dbName).Collection("probe")

	_, err := coll.Indexes().CreateOne(t.Context(), mongo.IndexModel{
		Keys: bson.D{{Key: "s", Value: 1}, {Key: "f", Value: 1}}, Options: options.Index().SetUnique(true),
	})
	require.NoError(t, err)

	for _, flag := range []string{"bad\xff", "nul\x00ok"} {
		_, err = coll.UpdateOne(t.Context(), bson.D{{Key: "s", Value: "s"}, {Key: "f", Value: flag}},
			bson.D{{Key: "$max", Value: bson.D{{Key: "at", Value: 1}}}}, options.UpdateOne().SetUpsert(true))
		require.NoError(t, err)

		var doc lastDoc
		require.NoError(t, coll.FindOne(t.Context(), bson.D{{Key: "f", Value: flag}}).Decode(&doc))
		assert.Equal(t, flag, doc.Flag)
	}
}
