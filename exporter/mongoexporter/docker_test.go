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
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	mongoImage = "mongo:9"
	bound      = 90 * time.Second
	dbName     = "usage"
	flagPlain  = "plain"
)

// The paths of the key fields in the _id, as the read side names them.
const (
	pathSet   = "_id.s"
	pathRes   = "_id.r"
	pathStart = "_id.b"
	pathFlag  = "_id.f"
)

type bucketID struct {
	Set   string `bson:"s"`
	Res   string `bson:"r"`
	Flag  string `bson:"f"`
	Start int64  `bson:"b"`
}

type bucketDoc struct {
	Exp time.Time `bson:"exp"`
	ID  bucketID  `bson:"_id"`
	N   int64     `bson:"n"`
}

type lastID struct {
	Set  string `bson:"s"`
	Flag string `bson:"f"`
}

type lastDoc struct {
	Exp *time.Time `bson:"exp"`
	ID  lastID     `bson:"_id"`
	At  int64      `bson:"at"`
}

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
	//nolint:errcheck // best-effort cleanup in test teardown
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

	//nolint:errcheck // best-effort cleanup in test teardown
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

	buckets := readAll[bucketDoc](t, client, "p_buckets", bson.D{{Key: pathRes, Value: "h"}})
	require.Len(t, buckets, len(keys))

	for _, doc := range buckets {
		want := int64(4)
		if doc.ID.Flag == flagPlain {
			want = 5
		}

		assert.Equal(t, want, doc.N, "counts add across flushes: %q", doc.ID.Flag)
		assert.Equal(t, "set.one", doc.ID.Set)
		assert.Equal(t, used.Truncate(time.Hour).Unix(), doc.ID.Start, "hour start")
		assert.True(t, doc.Exp.After(now()), "exp is a date in the future")
	}

	last := readAll[lastDoc](t, client, "p_last", bson.D{})
	require.Len(t, last, len(keys))

	for _, doc := range last {
		assert.Equal(t, used.Unix(), doc.At, "never moves back: %q", doc.ID.Flag)
		require.NotNil(t, doc.Exp)
	}

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("set.one", flagPlain, 1, now())}))

	after := readAll[lastDoc](t, client, "p_last", bson.D{{Key: pathFlag, Value: flagPlain}})
	require.Len(t, after, 1)
	assert.Equal(t, now().Unix(), after[0].At)
}

// explained is the plan of a find, as text.
func explained(t *testing.T, client *mongo.Client, collection string, find bson.D) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	find = append(bson.D{{Key: "find", Value: collection}}, find...)

	var plan bson.D

	err := client.Database(dbName).RunCommand(ctx,
		bson.D{{Key: "explain", Value: find}, {Key: "verbosity", Value: "queryPlanner"}}).Decode(&plan)
	require.NoError(t, err)

	raw, err := bson.MarshalExtJSON(plan, false, false)
	require.NoError(t, err)

	return string(raw)
}

// The helper indexes exist and the reads the next change makes are served from them (IXSCAN, no collection scan),
// through the paths of the _id. None of them is unique: the _id is the key.
func TestExporter_Real_Indexes(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)
	exp := newReal(t, uri, newClock(now()))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	events := make([]exporter.ExportableEvent, 0, 30)
	for i := range 30 {
		events = append(events, usageEvent("s", fmt.Sprintf("f%02d", i), 1, now().Add(-time.Second)))
	}

	require.NoError(t, exp.Export(t.Context(), events))

	for _, collection := range []string{"p_buckets", "p_last"} {
		specs := indexSpecs(t, client, collection)
		ttl, ok := specs["exp_ttl"]
		require.True(t, ok, collection)
		require.NotNil(t, ttl.ExpireAfterSeconds, collection)
		assert.Equal(t, int32(0), *ttl.ExpireAfterSeconds)

		for name, spec := range specs {
			assert.Nil(t, spec.Unique, "no unique index but the _id: %s", name)
		}
	}

	assert.Contains(t, indexSpecs(t, client, "p_buckets"), "read")
	assert.Contains(t, indexSpecs(t, client, "p_last"), "scan")

	hourSec := now().Truncate(time.Hour).Unix()

	// a range of buckets of one flag set and resolution, with and without a list of flags, in the order of the read
	for _, filter := range []bson.D{
		{
			{Key: pathSet, Value: "s"},
			{Key: pathRes, Value: "h"},
			{Key: pathStart, Value: bson.D{{Key: "$gte", Value: hourSec}}},
		},
		{
			{Key: pathSet, Value: "s"},
			{Key: pathRes, Value: "h"},
			{Key: pathStart, Value: bson.D{{Key: "$gte", Value: hourSec}}},
			{Key: pathFlag, Value: bson.D{{Key: "$in", Value: bson.A{"f01", "f07"}}}},
		},
	} {
		plan := explained(t, client, "p_buckets", bson.D{
			{
				Key:   "filter",
				Value: filter,
			},
			{Key: "sort", Value: bson.D{{Key: pathFlag, Value: 1}, {Key: pathStart, Value: 1}}},
		})
		assert.Contains(t, plan, "IXSCAN")
		assert.NotContains(t, plan, "COLLSCAN")
		assert.NotContains(t, plan, `"SORT"`, "the index gives the order")
	}

	// the scan of last uses in the order (use time, flag) of one flag set
	plan := explained(t, client, "p_last", bson.D{
		{Key: "filter", Value: bson.D{{Key: pathSet, Value: "s"}}},
		{Key: "sort", Value: bson.D{{Key: "at", Value: 1}, {Key: pathFlag, Value: 1}}},
		{Key: "collation", Value: bson.D{{Key: "locale", Value: "simple"}}},
		{Key: "limit", Value: 10},
	})
	assert.Contains(t, plan, "IXSCAN")
	assert.NotContains(t, plan, "COLLSCAN")
}

// Counts need no index: a dropped collection is made again by the next upsert with the _id index alone, and flushes
// of four exporters at once, with no index command in between, give exactly one document for each key and exact
// totals (the review of the first design found duplicate documents here). The helper indexes come back at the next
// check.
func TestExporter_Real_DroppedCollectionNeedsNoIndex(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)

	const (
		exporters = 4
		flushes   = 3
		keys      = 300
	)

	clock := newClock(now())
	events := make([]exporter.ExportableEvent, 0, keys)

	for i := range keys {
		events = append(events, usageEvent("s", fmt.Sprintf("flag-%03d", i), 1, now().Add(-time.Second)))
	}

	all := make([]*mongoexporter.Exporter, exporters)

	for i := range all {
		all[i] = newReal(t, uri, clock)
		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = all[i].Close() })

		require.NoError(t, all[i].Export(t.Context(), events[:1]), "the first flush ensures the indexes")
	}

	buckets := client.Database(dbName).Collection("p_buckets")
	require.NoError(t, buckets.Drop(t.Context()))

	errs := make([]error, exporters)

	var wg sync.WaitGroup

	for i, exp := range all {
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

	assert.Len(t, indexSpecs(t, client, "p_buckets"), 1, "no index command ran: only the _id index")

	docs := readAll[bucketDoc](t, client, "p_buckets", bson.D{})
	assert.Len(t, docs, 2*keys, "one hourly and one daily document for each key")

	for _, doc := range docs {
		assert.Equal(t, int64(exporters*flushes), doc.N, "%q %q", doc.ID.Res, doc.ID.Flag)
	}

	clock.Advance(time.Hour)
	require.NoError(t, all[0].Export(t.Context(), events[:1]))
	assert.Contains(t, indexSpecs(t, client, "p_buckets"), "exp_ttl", "the next check puts the expiry index back")
	assert.Contains(t, indexSpecs(t, client, "p_buckets"), "read")
}

// A collection that already has an index of the operator under one of our names with other options: the conflict
// loses only that index, the others are made, and the counts are written.
func TestExporter_Real_IndexConflictLosesOnlyThatIndex(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)
	exp := newReal(t, uri, newClock(now()))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	buckets := client.Database(dbName).Collection("p_buckets")
	_, err := buckets.Indexes().CreateOne(t.Context(), mongo.IndexModel{
		Keys: bson.D{{Key: expField, Value: 1}}, Options: options.Index().SetName("exp_ttl").SetExpireAfterSeconds(100),
	})
	require.NoError(t, err)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("s", "f", 1, now())}))

	specs := indexSpecs(t, client, "p_buckets")
	require.Contains(t, specs, "read", "the index after the conflicting one is made")
	require.NotNil(t, specs["exp_ttl"].ExpireAfterSeconds)
	assert.Equal(t, int32(100), *specs["exp_ttl"].ExpireAfterSeconds, "the index of the operator is left alone")
	assert.Contains(t, indexSpecs(t, client, "p_last"), "exp_ttl")
	assert.Len(t, readAll[bucketDoc](t, client, "p_buckets", bson.D{}), 2)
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
		//nolint:errcheck // best-effort cleanup in test teardown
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

	docs := readAll[bucketDoc](t, client, "p_buckets", bson.D{})
	assert.Len(t, docs, 2*keys)

	for _, doc := range docs {
		assert.Equal(t, int64(exporters*flushes), doc.N, "%q %q", doc.ID.Res, doc.ID.Flag)
	}
}

// A document that the validator of the collection refuses is dropped, and the others of the same flush are counted
// once, however often the manager sends the batch: a flag that is refused does not make the good ones grow.
func TestExporter_Real_RefusedDocumentIsDroppedAndTheRestCountsOnce(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)
	exp := newReal(t, uri, newClock(now()))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	err := client.Database(dbName).CreateCollection(t.Context(), "p_buckets", options.CreateCollection().SetValidator(
		bson.D{{Key: pathFlag, Value: bson.D{{Key: "$ne", Value: "bad"}}}}))
	require.NoError(t, err)

	events := make([]exporter.ExportableEvent, 0, 6)
	events = append(events, usageEvent("s", "bad", 1, now().Add(-time.Second)))

	for i := range 5 {
		events = append(events, usageEvent("s", fmt.Sprintf("good%d", i), 1, now().Add(-time.Second)))
	}

	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	for range 2 { // the manager's second attempt of the same batch
		require.NoError(t, exp.Export(ctx, events))
	}

	docs := readAll[bucketDoc](t, client, "p_buckets", bson.D{})
	assert.Len(t, docs, 10, "five good flags, hourly and daily; the refused one is not stored")

	for _, doc := range docs {
		assert.Equal(t, int64(2), doc.N, "two flushes, two counts: %q", doc.ID.Flag)
		assert.NotEqual(t, "bad", doc.ID.Flag)
	}

	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts that").Len(), "logged once, on the state change")
	assert.Len(t, readAll[lastDoc](t, client, "p_last", bson.D{}), 6, "the last use has no validator")
}

// A validator that refuses every document makes the flush fail with the code of the server: nothing is dropped.
func TestExporter_Real_ValidatorRefusingEverythingFailsTheFlush(t *testing.T) {
	t.Parallel()

	client, uri := startMongo(t)
	exp := newReal(t, uri, newClock(now()))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	err := client.Database(dbName).CreateCollection(t.Context(), "p_buckets", options.CreateCollection().SetValidator(
		bson.D{{Key: "absent", Value: bson.D{{Key: "$exists", Value: true}}}}))
	require.NoError(t, err)

	events := []exporter.ExportableEvent{
		usageEvent("s", "f1", 1, now().Add(-time.Second)), usageEvent("s", "f2", 1, now().Add(-time.Second)),
	}

	err = exp.Export(t.Context(), events)
	require.ErrorIs(t, err, mongoexporter.ErrWrite)

	code, ok := store.ReplyCode(err)
	assert.True(t, ok)
	assert.Equal(t, "121", code)
	assert.Empty(t, readAll[bucketDoc](t, client, "p_buckets", bson.D{}))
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

		var doc struct {
			Flag string `bson:"f"`
		}

		require.NoError(t, coll.FindOne(t.Context(), bson.D{{Key: "f", Value: flag}}).Decode(&doc))
		assert.Equal(t, flag, doc.Flag)
	}
}

// With w=0 the driver answers a bulk write with no error and an unacknowledged result, whatever the server did with
// it: the database reports it, so the flush fails and the counts are not taken for stored.
func TestExporter_Export_UnacknowledgedWriteConcern(t *testing.T) {
	t.Parallel()

	_, uri := startMongo(t)

	exp := newReal(t, uri+"/?w=0", newClock(now()))
	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	err := exp.Export(ctx, []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))})
	require.ErrorIs(t, err, mongoexporter.ErrUnacknowledged)
	require.ErrorIs(t, err, mongoexporter.ErrWrite)
}
