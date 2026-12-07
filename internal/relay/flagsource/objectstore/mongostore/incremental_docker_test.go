//go:build docker

package mongostore_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

const (
	realLimit  = 64 << 20
	bigPayload = 9 << 20
)

// stamp writes one flag document with the clock of the server in updatedAt ($currentDate), as a writer does.
func (m *realMongo) stamp(t *testing.T, coll, name string, fields ...bson.E) {
	t.Helper()

	set := bson.D{{Key: fieldFlag, Value: name}}
	for _, field := range fields {
		set = append(set, field)
	}

	_, err := m.admin.Database(database).Collection(coll).UpdateOne(t.Context(),
		bson.D{{Key: fieldFlag, Value: name}},
		bson.D{{Key: "$set", Value: set}, {Key: "$currentDate", Value: bson.D{{Key: "updatedAt", Value: true}}}},
		options.UpdateOne().SetUpsert(true))
	require.NoError(t, err)
}

func (m *realMongo) remove(t *testing.T, coll, name string) {
	t.Helper()

	_, err := m.admin.Database(database).Collection(coll).DeleteOne(t.Context(), bson.D{{Key: fieldFlag, Value: name}})
	require.NoError(t, err)
}

func TestMongoStore_RealServer_Incremental(t *testing.T) {
	t.Parallel()

	server := startMongo(t)
	reader := server.createUser(t, "increader", "increader-pw", readRole())

	t.Run("stamps, delta, count compare and the facet statement", func(t *testing.T) {
		t.Parallel()

		store := storeOn(t, reader, nil)

		server.stamp(t, "inc", "a")
		server.stamp(t, "inc", "b")

		first, err := store.Get(t.Context(), objectstore.GetRequest{Key: "inc.json", Limit: realLimit})
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{},"b":{}}`, string(first.Bytes))
		assert.False(t, first.Modified.IsZero(), "the stamps of the server are the update times")

		_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "inc.json", ETag: first.ETag, Limit: realLimit})
		require.ErrorIs(t, err, objectstore.ErrNotModified)

		stats := store.Stats()
		require.Len(t, stats, 1)
		assert.Equal(t, 1, stats[0].Stats.DeltaPasses, "the second pass is a delta of the real server")
		assert.True(t, stats[0].Stats.StoreNowSupplied)

		server.stamp(t, "inc", "a", bson.E{Key: "note", Value: 1})

		second, err := store.Get(t.Context(), objectstore.GetRequest{Key: "inc.json", ETag: first.ETag, Limit: realLimit})
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{"note":1},"b":{}}`, string(second.Bytes))

		server.remove(t, "inc", "b")

		third, err := store.Get(t.Context(), objectstore.GetRequest{Key: "inc.json", ETag: second.ETag, Limit: realLimit})
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{"note":1}}`, string(third.Bytes), "a hard delete is found by the count")
		assert.Equal(t, 2, store.Stats()[0].Stats.FullPasses)
	})

	t.Run("a delta over 16 MiB is a full read, not a failed pass", func(t *testing.T) {
		t.Parallel()

		store := storeOn(t, reader, nil)
		payload := strings.Repeat("x", bigPayload)

		server.stamp(t, "big", "a", bson.E{Key: "v", Value: payload})
		server.stamp(t, "big", "b", bson.E{Key: "v", Value: payload})

		first, err := store.Get(t.Context(), objectstore.GetRequest{Key: "big.json", Limit: realLimit})
		require.NoError(t, err)

		server.stamp(t, "big", "c")

		second, err := store.Get(t.Context(), objectstore.GetRequest{Key: "big.json", ETag: first.ETag, Limit: realLimit})
		require.NoError(t, err, "the facet answer is over the limit of a document: the pass reads in full")
		assert.Contains(t, string(second.Bytes), `"c":{}`)
		assert.Contains(t, string(second.Bytes), `"a":{"v":"xxx`)
		assert.Equal(t, 2, store.Stats()[0].Stats.FullPasses)
	})

	t.Run("a collection without updatedAt is read by find only", func(t *testing.T) {
		t.Parallel()

		store := storeOn(t, reader, nil)

		server.insert(t, "legacy", bson.D{{Key: fieldFlag, Value: "a"}})

		first, err := store.Get(t.Context(), objectstore.GetRequest{Key: "legacy.json", Limit: realLimit})
		require.NoError(t, err)
		assert.JSONEq(t, wantOneFlag, string(first.Bytes))

		_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "legacy.json", ETag: first.ETag, Limit: realLimit})
		require.ErrorIs(t, err, objectstore.ErrNotModified)
		assert.Zero(t, store.Stats()[0].Stats.DeltaPasses)
	})
}
