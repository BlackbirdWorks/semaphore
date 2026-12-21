//go:build docker

package mongostore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

// TestMongoStore_RealServer_DuplicateSameDelta: on a real server, a duplicate name with a newer stamp and a greater _id
// appears while the file is read by deltas. The file served is the winner of the full read of that pass, and a later
// change of the name is served.
func TestMongoStore_RealServer_DuplicateSameDelta(t *testing.T) {
	t.Parallel()

	server := startMongo(t)
	reader := server.createUser(t, "dupreader", "dupreader-pw", readRole())
	store := storeOn(t, reader, nil)

	server.optIn(t, "dup")
	server.stamp(t, "dup", "x", bson.E{Key: fieldNote, Value: "A"})
	server.stamp(t, "dup", "y")

	first, err := getKey(t, store, "dup.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"note":"A"},"y":{}}`, string(first.Bytes))

	_, err = getKey(t, store, "dup.json", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	require.Equal(t, 1, store.Stats()[0].Stats.DeltaPasses)

	// the greatest _id there is: it wins the full read's tie-break whatever the stamps are
	server.insert(t, "dup", bson.D{
		{Key: fieldID, Value: bson.ObjectID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		{Key: fieldFlag, Value: "x"},
		{Key: fieldNote, Value: "B"},
		{Key: fieldUpdatedAt, Value: bson.NewDateTimeFromTime(time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC))},
	})

	second, err := getKey(t, store, "dup.json", first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"note":"B"},"y":{}}`, string(second.Bytes), "the full read's winner, not the old bytes")
	assert.NotEqual(t, first.ETag, second.ETag)

	server.stamp(t, "dup", "y", bson.E{Key: fieldNote, Value: "Y2"})

	third, err := getKey(t, store, "dup.json", second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"x":{"note":"B"},"y":{"note":"Y2"}}`, string(third.Bytes), "later changes are served")
}
