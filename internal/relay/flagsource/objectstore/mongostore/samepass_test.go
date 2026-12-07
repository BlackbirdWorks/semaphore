package mongostore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

func noted(id int, name, note string, ms int64) bson.D {
	return flagDoc(id, name, bson.E{Key: fieldNote, Value: note}, bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(ms)})
}

// TestMongoStore_Get_DuplicateSameDelta: a duplicate name that arrives with a newer stamp and a greater _id makes the
// pass read in full. The served bytes are the full read's winner at once, the ETag moves, and later changes of the
// name are served: no delta of the pass is held back from the compare of the full read.
func TestMongoStore_Get_DuplicateSameDelta(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, noted(1, "x", "A", serverNow-600_000), stamped(9, "y", serverNow-700_000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"note":"A"},"y":{}}`, string(first.Bytes))

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	require.Equal(t, 1, statsOf(t, store).DeltaPasses, "the second pass is a delta")

	env.srv.Upsert(database, collection, noted(2, "x", "B", serverNow-300_000))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(
		t,
		`{"x":{"note":"B"},"y":{}}`,
		string(second.Bytes),
		"the winner of the full read, not the old bytes",
	)
	assert.NotEqual(t, first.ETag, second.ETag)
	assert.Equal(t, deltaset.CauseDuplicateNames, causeOf(t, store))

	env.srv.Upsert(database, collection, noted(2, "x", "B2", serverNow-100_000))

	third, err := read(t.Context(), store, keyFlags, second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"note":"B2"},"y":{}}`, string(third.Bytes), "a later change of the name is served")
}

// TestMongoStore_Get_UnstampedSameDelta: a document without an update time that appears in the pass of a change of
// another flag, with the change the whole difference the delta could see: the file carries the change.
func TestMongoStore_Get_UnstampedSameDelta(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, noted(1, "a", "A", serverNow-600_000), noted(2, "b", "B", serverNow-600_000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	env.srv.Upsert(database, collection, noted(1, "a", "A2", serverNow-1000))
	// the same definition, no update time any more
	env.srv.Upsert(database, collection, flagDoc(2, "b", bson.E{Key: fieldNote, Value: "B"}))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"A2"},"b":{"note":"B"}}`, string(second.Bytes))
	assert.NotEqual(t, first.ETag, second.ETag)
	assert.Equal(t, deltaset.CauseDocumentsWithoutUpdateTime, causeOf(t, store))
}

// TestMongoStore_Get_DeleteSameDelta: a hard delete (the count disagrees) and a change of another flag in one pass: the
// full read of the pass serves both.
func TestMongoStore_Get_DeleteSameDelta(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, noted(1, "a", "A", serverNow-600_000), noted(2, "b", "B", serverNow-600_000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	env.srv.Remove(database, collection, 2)
	env.srv.Upsert(database, collection, noted(1, "a", "A2", serverNow-1000))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"A2"}}`, string(second.Bytes))
	assert.NotEqual(t, first.ETag, second.ETag)
}

// TestMongoStore_Get_TooLargeSameDelta: a delta the server cannot answer for its size is a full read in the same pass,
// which serves the change.
func TestMongoStore_Get_TooLargeSameDelta(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, noted(1, "a", "A", serverNow-600_000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	env.srv.SetMaxDocument(10)
	env.srv.Upsert(database, collection, noted(1, "a", "A2", serverNow-1000))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"A2"}}`, string(second.Bytes))
	assert.NotEqual(t, first.ETag, second.ETag)
}
