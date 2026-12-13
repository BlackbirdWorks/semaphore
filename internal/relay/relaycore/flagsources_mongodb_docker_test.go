//go:build docker

package relaycore_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/testhelpers/mongoreal"
)

// mongoRelayAt starts a relay on a real server at the URI.
func mongoRelayAt(t *testing.T, uri, extra string) *rig {
	t.Helper()

	opts := secretOptions(map[string]string{mongoURIEnv: uri})
	doc := "version: 2\nconnections:\n  mongo:\n    type: mongodb\n    database: " + mongoDB + "\n" +
		"    uri: {fromEnv: " + mongoURIEnv + "}\n" + extra +
		"flags:\n  sources:\n    - {connection: mongo, key: a.json}\n" +
		"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

	return startFlags(t, doc, opts, &flagStore{})
}

// realWrite replaces the documents of the collection of the database of the tests on the real server.
func realWrite(t *testing.T, srv *mongoreal.Server, collection string, docs ...bson.D) {
	t.Helper()

	coll := srv.Admin.Database(mongoDB).Collection(collection)
	require.NoError(t, coll.Drop(t.Context()))

	if len(docs) == 0 {
		require.NoError(t, srv.Admin.Database(mongoDB).CreateCollection(t.Context(), collection))

		return
	}

	many := make([]any, 0, len(docs))
	for _, doc := range docs {
		many = append(many, doc)
	}

	_, err := coll.InsertMany(t.Context(), many)
	require.NoError(t, err)
}

// The relay on a real single-node replica set: the change stream asks the change source for a pass, so a change of the
// collection is served without a tick of the reader (the reader has no clock here: nothing but the stream starts a
// pass), and a collection that is dropped keeps its flags and is served again when it is back.
func TestE2E_FlagSourcesMongoDBRealWatch(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "remd-mongo-relay", true)
	realWrite(t, srv, mongoCollection, flagDoc(1))

	harness := mongoRelayAt(t, srv.URI, "")
	first := harness.awaitFirstPull(t)

	require.Eventually(t, func() bool {
		watches := harness.core.Status().MongoDBWatches

		return len(watches) == 1 && watches[0].Watch.State == mongostore.WatchWatching
	}, waitBound, time.Millisecond)

	start := time.Now()

	// the document is replaced in place: dropping the collection first would make the flag file missing for a moment
	_, err := srv.Admin.Database(mongoDB).Collection(mongoCollection).ReplaceOne(t.Context(),
		bson.D{{Key: fieldID, Value: 1}}, flagDoc(10))
	require.NoError(t, err)

	harness.awaitGeneration(t, first+1)
	t.Logf("a change is served after %s", time.Since(start))

	got, route := harness.value("")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 10, got)

	require.NoError(t, srv.Admin.Database(mongoDB).Collection(mongoCollection).Drop(t.Context()))
	require.Eventually(t, func() bool { return len(harness.core.Status().FlagSources.Data.Invalid) > 0 },
		waitBound, time.Millisecond)

	got, _ = harness.value("")
	assert.EqualValues(t, 10, got, "the flags of a dropped collection stay served")

	invalid := harness.core.Status().FlagSources.Data.Invalid
	require.Len(t, invalid, 1)
	assert.True(t, invalid[0].KeptPrevious)

	// the collection is back with new content: served through the watch alone (the reader has no tick here), also
	// although the flag file was missing a moment ago
	realWrite(t, srv, mongoCollection, flagDoc(20))

	require.Eventually(t, func() bool {
		got, _ = harness.value("")

		return assert.ObjectsAreEqualValues(20, got)
	}, waitBound, time.Millisecond)

	require.Eventually(t, func() bool { return len(harness.core.Status().FlagSources.Data.Invalid) == 0 },
		waitBound, time.Millisecond)
}

// A real standalone server has no change streams: the relay starts, says so in /info and serves the flags by the poll.
func TestE2E_FlagSourcesMongoDBRealStandalone(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "remd-mongo-relay-sa", false)
	realWrite(t, srv, mongoCollection, flagDoc(1))

	harness := mongoRelayAt(t, srv.URI, "")
	first := harness.awaitFirstPull(t)

	require.Eventually(t, func() bool {
		watches := harness.core.Status().MongoDBWatches

		return len(watches) == 1 && watches[0].Watch.State == mongostore.WatchNotAvailable
	}, waitBound, time.Millisecond)

	assert.Equal(t, mongostore.WatchReasonStandalone, harness.core.Status().MongoDBWatches[0].Watch.Reason)

	_, err := srv.Admin.Database(mongoDB).Collection(mongoCollection).ReplaceOne(t.Context(),
		bson.D{{Key: fieldID, Value: 1}}, flagDoc(10))
	require.NoError(t, err)

	harness.poll(t)
	harness.awaitGeneration(t, first+1)

	got, _ := harness.value("")
	assert.EqualValues(t, 10, got)
}

// The segments of a real server: the members, a new version, and a collection that is dropped keeps the members.
func TestE2E_SegmentsMongoDBReal(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "remd-mongo-relay-seg", false)

	writeReal := func(version int, ids ...string) {
		docs := make([]bson.D, 0, len(ids))
		for _, id := range ids {
			docs = append(docs, bson.D{{Key: fieldID, Value: id}})
		}

		realWrite(t, srv, segBeta, docs...)

		_, err := srv.Admin.Database(mongoDB).Collection("versions").ReplaceOne(t.Context(),
			bson.D{{Key: fieldID, Value: segBeta}},
			bson.D{{Key: fieldID, Value: segBeta}, {Key: fieldVersion, Value: strconv.Itoa(version)}},
			options.Replace().SetUpsert(true))
		require.NoError(t, err)
	}

	writeReal(1, "user")

	harness, gate := segmentsRelay(t, srv.URI)

	isMember := func() bool {
		got, _ := harness.value("key-one")

		return got == 1
	}
	isStale := func() bool { return harness.core.Status().Segments.Bindings.Connections[0].Stale > 0 }

	gate.tickUntil(t, "the members are loaded", isMember)

	writeReal(2, "other")
	gate.tickUntil(t, "the new members are served", func() bool { return !isMember() })

	writeReal(3, "user")
	gate.tickUntil(t, "the member is back", isMember)

	require.NoError(t, srv.Admin.Database(mongoDB).Collection(segBeta).Drop(t.Context()))
	_, err := srv.Admin.Database(mongoDB).Collection("versions").ReplaceOne(t.Context(),
		bson.D{{Key: fieldID, Value: segBeta}}, bson.D{{Key: fieldID, Value: segBeta}, {Key: fieldVersion, Value: "4"}})
	require.NoError(t, err)

	gate.tickUntil(t, "the set is stale", isStale)
	assert.True(t, isMember(), "the members that were loaded stay served")

	writeReal(5, "user", "carol")
	gate.tickUntil(t, "the set is current", func() bool { return !isStale() })
	gate.tickUntil(t, "the member is served from the new set", isMember)
}
