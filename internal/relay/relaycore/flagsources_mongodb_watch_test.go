package relaycore_test

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	mongoDB         = "flags"
	mongoCollection = "a"
	mongoURIEnv     = "MONGO_URI"
	fieldUpdated    = "updatedAt"
	// fieldID, fieldVersion and segBeta are names that the documents of the tests use.
	fieldID      = "_id"
	fieldVersion = "version"
	segBeta      = "beta"
	// missingSkip is the most passes that the reader skips a flag file that was missing.
	missingSkip  = 8
	watchOffLine = "    watch: false\n"
)

// flagDoc is the document of the flag f, valued value, as GO Feature Flag stores it.
func flagDoc(value int) bson.D {
	return bson.D{
		{Key: fieldID, Value: 1},
		{Key: "flag", Value: flagName},
		{Key: "variations", Value: bson.D{{Key: "v", Value: value}}},
		{Key: "defaultRule", Value: bson.D{{Key: "variation", Value: "v"}}},
	}
}

// mongoRelay starts a relay in the test's bubble on an in-memory fake MongoDB server: the collection is the flag file
// of the flags section. extra is added to the connection (watch: false).
func mongoRelay(t *testing.T, srv *mongofake.Server, extra string) *rig {
	t.Helper()

	opts := secretOptions(map[string]string{mongoURIEnv: srv.URI()})
	doc := "version: 2\nconnections:\n  mongo:\n    type: mongodb\n    database: " + mongoDB + "\n" +
		"    uri: {fromEnv: " + mongoURIEnv + "}\n" + extra +
		"flags:\n  sources:\n    - {connection: mongo, key: a.json}\n" +
		"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

	return startFlags(t, doc, opts, &flagStore{
		bubble: true,
		tune:   func(deps *relaycore.Deps) { deps.MongoDialer = srv.DialContext },
	})
}

// The change stream of a mongodb connection asks the change source for a pass at once: a change of the collection is
// served without a tick of the reader. With the stream off, or on a server that has none, the change waits for the
// poll and the flags stay served.
func TestE2E_FlagSourcesMongoDBWatch(t *testing.T) {
	t.Parallel()

	type row struct {
		arrange   func(*mongofake.Server)
		conn      string
		wantState string
		wantTick  bool
	}

	rows(t, map[string]row{
		"the watch is on by default": {arrange: replicaSet, wantState: mongostore.WatchWatching},
		"the watch is off": {
			arrange: replicaSet, conn: watchOffLine, wantTick: true, wantState: mongostore.WatchOff,
		},
		"a standalone server": {wantTick: true, wantState: mongostore.WatchNotAvailable},
	}, func(t *testing.T, tt row) {
		t.Helper()

		srv := mongofake.NewInMemory(t)
		srv.Set(mongoDB, mongoCollection, flagDoc(1))

		if tt.arrange != nil {
			tt.arrange(srv)
		}

		harness := mongoRelay(t, srv, tt.conn)
		first := harness.awaitFirstPull(t)

		if tt.wantState == mongostore.WatchWatching {
			<-srv.StreamOpened()
		}

		synctest.Wait()

		watches := harness.core.Status().MongoDBWatches
		require.Len(t, watches, 1)
		assert.Equal(t, "mongo", watches[0].Connection)
		assert.Equal(t, tt.wantState, watches[0].Watch.State)

		srv.Set(mongoDB, mongoCollection, flagDoc(10))

		if tt.wantTick {
			harness.poll(t)
		}

		harness.awaitGeneration(t, first+1)
		harness.wantServes(t, "", flagruntime.RouteFlagSet, 10)

		if !tt.wantTick {
			assert.Positive(t, harness.core.Status().MongoDBWatches[0].Watch.Events, "the watch asked for the pass")
		}
	})
}

// replicaSet makes the fake serve change streams.
func replicaSet(srv *mongofake.Server) { srv.EnableChangeStreams() }

// A collection that is dropped keeps its flags, the status says so, and the flags follow when the collection is made
// again, with the change stream and without it.
func TestE2E_FlagSourcesMongoDBDroppedCollection(t *testing.T) {
	t.Parallel()

	type row struct {
		conn  string
		watch bool
	}

	rows(t, map[string]row{
		"watch true":  {watch: true, conn: "    watch: true\n"},
		"watch false": {watch: false, conn: watchOffLine},
	}, func(t *testing.T, tt row) {
		t.Helper()

		srv := mongofake.NewInMemory(t)
		srv.EnableChangeStreams()
		srv.Set(mongoDB, mongoCollection, flagDoc(1))

		harness := mongoRelay(t, srv, tt.conn)
		harness.awaitFirstPull(t)

		if tt.watch {
			<-srv.StreamOpened()
		}

		srv.Drop(mongoDB, mongoCollection)

		if tt.watch {
			synctest.Wait()
		} else {
			harness.poll(t)
		}

		harness.wantServes(t, "", flagruntime.RouteFlagSet, 1)

		assert.Equal(t, []flagdata.Problem{{
			File:         "the flags section of the bootstrap file",
			Reason:       "flags mongo/a.json: the object does not exist",
			Kind:         flagdata.ProblemMissing,
			KeptPrevious: true,
		}}, harness.invalid())

		// the collection is back with a new value: served, and the problem is gone. With the watch the event does it
		// alone; without it the reader is ticked (a flag file that was missing is not asked for in every pass: up to
		// eight passes are skipped).
		srv.Set(mongoDB, mongoCollection, flagDoc(5))

		if tt.watch {
			synctest.Wait()
		} else {
			for range missingSkip + 1 {
				got, _ := harness.value("")
				if assert.ObjectsAreEqualValues(5, got) {
					break
				}

				harness.poll(t)
			}
		}

		harness.wantServes(t, "", flagruntime.RouteFlagSet, 5)
		assert.Empty(t, harness.invalid())
	})
}
