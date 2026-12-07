//go:build docker

package mongostore_test

import (
	"bytes"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/mongoreal"
)

const (
	realLimit  = 64 << 20
	bigPayload = 9 << 20
)

// stamp writes one flag document with the clock of the server in updatedAt ($currentDate), as a writer does.
func (m *realMongo) stamp(t *testing.T, coll, name string, fields ...bson.E) {
	t.Helper()

	set := append(bson.D{{Key: fieldFlag, Value: name}}, fields...)

	_, err := m.admin.Database(database).Collection(coll).UpdateOne(t.Context(),
		bson.D{{Key: fieldFlag, Value: name}},
		bson.D{{Key: opSet, Value: set}, {Key: "$currentDate", Value: bson.D{{Key: fieldUpdatedAt, Value: true}}}},
		options.UpdateOne().SetUpsert(true))
	require.NoError(t, err)
}

func (m *realMongo) remove(t *testing.T, coll, name string) {
	t.Helper()

	_, err := m.admin.Database(database).Collection(coll).DeleteOne(t.Context(), bson.D{{Key: fieldFlag, Value: name}})
	require.NoError(t, err)
}

// The bytes and the ETag that the build of main (before the incremental reads) serves for the collection of
// mongooseDocuments on a real server: a collection without the index must serve the same, byte for byte.
const (
	mongooseBody = `{"alpha":{"__v":0,"createdAt":"2023-11-14T22:13:20Z","defaultRule":{"variation":"on"},` +
		`"updatedAt":"2023-11-14T22:21:40Z","variations":{"off":false,"on":true}},` +
		`"beta":{"createdAt":"2023-11-14T22:15:00Z","percentage":12.5,"updatedAt":"2023-11-14T22:28:20Z"}}`
	mongooseETag = "9b4bf5b761cda71b9a65b80cfee01593cc66bd46d506f0872b02d6237b0aad6b"
)

// mongooseDocuments are documents as Mongoose writes them: a Date createdAt and updatedAt on every document.
func mongooseDocuments() []any {
	return []any{
		bson.D{
			{Key: fieldID, Value: 1},
			{Key: fieldFlag, Value: "alpha"},
			{Key: fieldVariations, Value: bson.D{{Key: "on", Value: true}, {Key: fieldOff, Value: false}}},
			{Key: fieldDefault, Value: bson.D{{Key: fieldVariation, Value: "on"}}},
			{Key: "createdAt", Value: bson.DateTime(1_700_000_000_000)},
			{Key: fieldUpdatedAt, Value: bson.DateTime(1_700_000_500_000)},
			{Key: "__v", Value: int32(0)},
		},
		bson.D{
			{Key: fieldID, Value: 2},
			{Key: fieldFlag, Value: "beta"},
			{Key: fieldPercentage, Value: 12.5},
			{Key: "createdAt", Value: bson.DateTime(1_700_000_100_000)},
			{Key: fieldUpdatedAt, Value: bson.DateTime(1_700_000_900_000)},
		},
	}
}

// optIn creates the index that opts the collection in to incremental reads: updatedAt and flag, under the name the
// store hints.
func (m *realMongo) optIn(t *testing.T, coll string) {
	t.Helper()

	m.run(t, bson.D{
		{Key: "createIndexes", Value: coll},
		{Key: "indexes", Value: bson.A{bson.D{
			{Key: "key", Value: bson.D{{Key: fieldUpdatedAt, Value: 1}, {Key: fieldFlag, Value: 1}}},
			{Key: fieldName, Value: indexName},
		}}},
	})
}

// dropIn drops the index again.
func (m *realMongo) dropIn(t *testing.T, coll string) {
	t.Helper()

	m.run(t, bson.D{{Key: "dropIndexes", Value: coll}, {Key: "index", Value: indexName}})
}

// elapsed is a clock the test moves.
type elapsed struct{ nanos atomic.Int64 }

func (e *elapsed) now() time.Duration { return time.Duration(e.nanos.Load()) }

// optedStore is a store whose clock the test moves.
func optedStore(t *testing.T, uri string) (*mongostore.Store, *elapsed) {
	t.Helper()

	clock := &elapsed{}

	return storeOn(t, uri, func(cfg *mongostore.Config) { cfg.Timing = deltaset.Config{Elapsed: clock.now} }), clock
}

func getKey(t *testing.T, store *mongostore.Store, key, etag string) (objectstore.Object, error) {
	t.Helper()

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: realLimit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

func TestMongoStore_RealServer_Incremental(t *testing.T) {
	t.Parallel()

	server := startMongo(t)
	reader := server.createUser(t, "increader", "increader-pw", readRole())

	scenarios := []struct {
		run  func(t *testing.T, server *realMongo, reader string)
		name string
	}{
		{name: "stamps, delta, count compare", run: realDelta},
		{name: "a delta of documents over 9 MiB each is no failed pass", run: realBigDocuments},
		{name: "a collection without the index is read as before, byte for byte", run: realNoIndex},
		{name: "the index created while running turns deltas on, dropped it turns them off", run: realIndexLifecycle},
		{name: "a role that can only find reads and opts in", run: realFindOnly},
		{name: "an index of that name on updatedAt alone is slower, not wrong", run: realSingleKey},
		{name: "$currentDate and a pipeline update with $$NOW are both seen by the next delta", run: realStampers},
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			scenario.run(t, server, reader)
		})
	}
}

func realDelta(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	store := storeOn(t, reader, nil)

	server.optIn(t, "inc")
	server.stamp(t, "inc", "a")
	server.stamp(t, "inc", "b")

	first, err := getKey(t, store, keyInc, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{}}`, string(first.Bytes), "updatedAt is the update time, no part of the flag")
	assert.False(t, first.Modified.IsZero(), "the stamps of the server are the update times")

	_, err = getKey(t, store, keyInc, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	stats := store.Stats()
	require.Len(t, stats, 1)
	assert.Equal(t, 1, stats[0].Stats.DeltaPasses, "the second pass is a delta of the real server")
	assert.True(t, stats[0].Stats.StoreNowSupplied)

	server.stamp(t, "inc", "a", bson.E{Key: fieldNote, Value: 1})

	second, err := getKey(t, store, keyInc, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":1},"b":{}}`, string(second.Bytes))

	server.remove(t, "inc", "b")

	third, err := getKey(t, store, keyInc, second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":1}}`, string(third.Bytes), "a hard delete is found by the count")
	assert.Equal(t, 2, store.Stats()[0].Stats.FullPasses)
}

func realBigDocuments(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	store := storeOn(t, reader, nil)
	payload := strings.Repeat("x", bigPayload)

	server.optIn(t, "big")
	server.stamp(t, "big", "a", bson.E{Key: "v", Value: payload})
	server.stamp(t, "big", "b", bson.E{Key: "v", Value: payload})

	first, err := getKey(t, store, "big.json", "")
	require.NoError(t, err)

	server.stamp(t, "big", "c")

	second, err := getKey(t, store, "big.json", first.ETag)
	require.NoError(t, err, "the count document stays small however large the flags are")
	assert.Contains(t, string(second.Bytes), `"c":{}`)
	assert.Contains(t, string(second.Bytes), `"a":{"v":"xxx`)
	assert.Equal(t, 1, store.Stats()[0].Stats.FullPasses)
	assert.Equal(t, 1, store.Stats()[0].Stats.DeltaPasses)
}

// realNoIndex: no index, so the hint is refused (code 2) and the same pass reads with the plain find; Mongoose-style
// documents give the bytes and the ETag of main, and the file is not listed as an incremental one.
func realNoIndex(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	store := storeOn(t, reader, nil)

	server.insert(t, "mongoose", mongooseDocuments()...)

	first, err := getKey(t, store, "mongoose.json", "")
	require.NoError(t, err, "the refused hint does not fail the pass: the same pass reads in full")
	assert.JSONEq(t, mongooseBody, string(first.Bytes))
	assert.True(t, bytes.Equal([]byte(mongooseBody), first.Bytes), "the same bytes, not only the same JSON")
	assert.Equal(t, mongooseETag, first.ETag)

	_, err = getKey(t, store, "mongoose.json", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Empty(t, store.Stats(), "a collection without the index is not an incremental file")
}

func realIndexLifecycle(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	store, clock := optedStore(t, reader)

	server.stamp(t, "life", "a")

	first, err := getKey(t, store, "life.json", "")
	require.NoError(t, err)
	assert.Contains(t, string(first.Bytes), fieldUpdatedAt, "no index: the date stays in the flag")
	assert.Empty(t, store.Stats())

	server.optIn(t, "life")
	clock.nanos.Add(int64(11 * time.Minute)) // the question of the opt-in is asked again every 10 minutes

	second, err := getKey(t, store, "life.json", first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(second.Bytes))
	require.Len(t, store.Stats(), 1, "the index is noticed")

	server.stamp(t, "life", "b")

	third, err := getKey(t, store, "life.json", second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{}}`, string(third.Bytes))
	assert.Positive(t, store.Stats()[0].Stats.DeltaPasses, "with the index the passes are deltas")

	server.dropIn(t, "life")
	server.stamp(t, "life", "c")

	fourth, err := getKey(t, store, "life.json", third.ETag)
	require.NoError(t, err, "the dropped index fails no pass: the same pass reads in full")
	assert.Contains(t, string(fourth.Bytes), `"c":{`)
	assert.Contains(t, string(fourth.Bytes), fieldUpdatedAt, "dropped: read as before")
	require.Len(t, store.Stats(), 1, "a file that had the index stays listed")
	assert.Equal(t, deltaset.CauseIndexDropped, store.Stats()[0].Cause)
}

func realSingleKey(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	server.run(t, bson.D{
		{Key: "createIndexes", Value: "single"},
		{Key: "indexes", Value: bson.A{bson.D{
			{Key: "key", Value: bson.D{{Key: fieldUpdatedAt, Value: 1}}}, {Key: fieldName, Value: indexName},
		}}},
	})
	server.stamp(t, "single", "a")

	store := storeOn(t, reader, nil)

	first, err := getKey(t, store, "single.json", "")
	require.NoError(t, err)

	server.stamp(t, "single", "b")
	server.remove(t, "single", "a")

	second, err := getKey(t, store, "single.json", first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"b":{}}`, string(second.Bytes))
	assert.Len(t, store.Stats(), 1)
}

func realFindOnly(t *testing.T, server *realMongo, _ string) {
	t.Helper()

	server.optIn(t, "finder")
	server.stamp(t, "finder", "a")
	server.run(t, bson.D{
		{Key: "createRole", Value: "inc-find-only"},
		{Key: rolesField, Value: bson.A{}},
		{Key: "privileges", Value: bson.A{privilege("finder")}},
	})

	uri := server.createUser(t, "incfinder", "incfinder-pw",
		bson.A{bson.D{{Key: fieldRole, Value: "inc-find-only"}, {Key: "db", Value: database}}})
	store := storeOn(t, uri, nil)

	first, err := getKey(t, store, "finder.json", "")
	require.NoError(t, err)
	assert.Contains(t, string(first.Bytes), `"a":{`)

	server.stamp(t, "finder", "b")

	second, err := getKey(t, store, "finder.json", first.ETag)
	require.NoError(t, err)
	assert.Contains(t, string(second.Bytes), `"b":{`)
	assert.Len(t, store.Stats(), 1, "find on the collection is enough for the hinted aggregate and the union")
}

func realStampers(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	store := storeOn(t, reader, nil)

	server.optIn(t, "stampers")
	server.stamp(t, "stampers", "a")
	server.stamp(t, "stampers", "b")

	first, err := getKey(t, store, "stampers.json", "")
	require.NoError(t, err)

	// a writer that stamps with $currentDate (the helper), and one that stamps with $$NOW in a pipeline update
	server.stamp(t, "stampers", "a", bson.E{Key: fieldNote, Value: 1})

	_, err = server.admin.Database(database).Collection("stampers").UpdateOne(t.Context(),
		bson.D{{Key: fieldFlag, Value: "b"}},
		mongo.Pipeline{
			{{Key: opSet, Value: bson.D{{Key: fieldNote, Value: 2}, {Key: fieldUpdatedAt, Value: "$$NOW"}}}},
		})
	require.NoError(t, err)

	second, err := getKey(t, store, "stampers.json", first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":1},"b":{"note":2}}`, string(second.Bytes))
	assert.Equal(t, 1, store.Stats()[0].Stats.DeltaPasses)
	assert.Equal(t, 1, store.Stats()[0].Stats.FullPasses, "both stamps were seen by a delta, no full read")
}

// TestMongoStore_RealReplicaSet_Incremental: on a replica set the statement runs under the read concern snapshot; on
// the standalone server of the tests above it is refused (code 123) and the store reads with the default.
func TestMongoStore_RealReplicaSet_Incremental(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "inc-rs", true)
	coll := srv.Admin.Database(database).Collection("rs")

	_, err := coll.Indexes().CreateOne(t.Context(), mongo.IndexModel{
		Keys: bson.D{
			{Key: fieldUpdatedAt, Value: 1},
			{Key: fieldFlag, Value: 1},
		},
		Options: options.Index().SetName(indexName),
	})
	require.NoError(t, err)

	stamp := func(name string, fields ...bson.E) {
		_, upsertErr := coll.UpdateOne(t.Context(), bson.D{{Key: fieldFlag, Value: name}},
			bson.D{
				{Key: opSet, Value: append(bson.D{{Key: fieldFlag, Value: name}}, fields...)},
				{Key: "$currentDate", Value: bson.D{{Key: fieldUpdatedAt, Value: true}}},
			}, options.UpdateOne().SetUpsert(true))
		require.NoError(t, upsertErr)
	}

	store := storeOn(t, srv.URI, nil)

	stamp("a")

	first, err := getKey(t, store, "rs.json", "")
	require.NoError(t, err)

	stamp("b")

	second, err := getKey(t, store, "rs.json", first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{}}`, string(second.Bytes))
	assert.Equal(t, 1, store.Stats()[0].Stats.DeltaPasses, "the snapshot read concern is accepted by a replica set")
}
