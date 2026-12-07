package relaycore_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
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
	missingSkip = 8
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

// mongoRelay starts a relay on a fake MongoDB server: the collection is the flag file of the flags section. extra is
// added to the connection (watch: false).
func mongoRelay(t *testing.T, srv *mongofake.Server, extra string) *rig {
	t.Helper()

	return mongoRelayAt(t, srv.URI(), extra)
}

// mongoRelayAt is [mongoRelay] on a server at the URI.
func mongoRelayAt(t *testing.T, uri, extra string) *rig {
	t.Helper()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL, mongoURIEnv: uri})
	doc := "version: 2\nconnections:\n  mongo:\n    type: mongodb\n    database: " + mongoDB + "\n" +
		"    uri: {fromEnv: " + mongoURIEnv + "}\n" + extra +
		"flags:\n  sources:\n    - {connection: mongo, key: a.json}\n" +
		"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

	return startFlags(t, doc, opts, &flagStore{})
}

// The change stream of a mongodb connection asks the change source for a pass at once: a change of the collection is
// served without a tick of the reader. With the stream off, or on a server that has none, the change waits for the
// poll and the flags stay served.
func TestE2E_FlagSourcesMongoDBWatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange   func(*mongofake.Server)
		name      string
		conn      string
		wantState string
		wantTick  bool
	}{
		{name: "the watch is on by default", arrange: replicaSet, wantState: mongostore.WatchWatching},
		{
			name: "the watch is off", arrange: replicaSet, conn: "    watch: false\n", wantTick: true,
			wantState: mongostore.WatchOff,
		},
		{name: "a standalone server", wantTick: true, wantState: mongostore.WatchNotAvailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Set(mongoDB, mongoCollection, flagDoc(1))

			if tt.arrange != nil {
				tt.arrange(srv)
			}

			harness := mongoRelay(t, srv, tt.conn)
			first := harness.awaitFirstPull(t)

			require.Eventually(t, func() bool {
				watches := harness.core.Status().MongoDBWatches

				return len(watches) == 1 && watches[0].Watch.State == tt.wantState
			}, waitBound, time.Millisecond)

			assert.Equal(t, "mongo", harness.core.Status().MongoDBWatches[0].Connection)

			if tt.wantState == mongostore.WatchWatching {
				<-srv.StreamOpened()
			}

			srv.Set(mongoDB, mongoCollection, flagDoc(10))

			if tt.wantTick {
				harness.poll(t)
			}

			harness.awaitGeneration(t, first+1)

			got, route := harness.value("")
			assert.Equal(t, flagruntime.RouteFlagSet, route)
			assert.EqualValues(t, 10, got)

			if !tt.wantTick {
				assert.Positive(t, harness.core.Status().MongoDBWatches[0].Watch.Events, "the watch asked for the pass")
			}
		})
	}
}

// replicaSet makes the fake serve change streams.
func replicaSet(srv *mongofake.Server) { srv.EnableChangeStreams() }

// A collection that is dropped keeps its flags, the status says so, and the flags follow when the collection is made
// again, with the change stream and without it.
func TestE2E_FlagSourcesMongoDBDroppedCollection(t *testing.T) {
	t.Parallel()

	for _, watch := range []bool{true, false} {
		t.Run("watch "+strconv.FormatBool(watch), func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.EnableChangeStreams()
			srv.Set(mongoDB, mongoCollection, flagDoc(1))

			extra := "    watch: " + strconv.FormatBool(watch) + "\n"
			harness := mongoRelay(t, srv, extra)
			harness.awaitFirstPull(t)

			if watch {
				<-srv.StreamOpened()
			}

			srv.Drop(mongoDB, mongoCollection)

			if watch {
				require.Eventually(t, func() bool { return len(harness.core.Status().FlagSources.Data.Invalid) > 0 },
					waitBound, time.Millisecond)
			} else {
				harness.poll(t)
			}

			got, route := harness.value("")
			assert.Equal(t, flagruntime.RouteFlagSet, route, "the flags stay served")
			assert.EqualValues(t, 1, got)

			invalid := harness.core.Status().FlagSources.Data.Invalid
			require.Len(t, invalid, 1)
			assert.True(t, invalid[0].KeptPrevious)
			assert.Contains(t, invalid[0].Reason, "the object does not exist")

			// the collection is back with a new value: served, and the problem is gone. With the watch the event does it
			// alone; without it the reader is ticked (a flag file that was missing is not asked for in every pass: up to
			// eight passes are skipped).
			srv.Set(mongoDB, mongoCollection, flagDoc(5))

			for range missingSkip + 1 {
				got, _ = harness.value("")
				if assert.ObjectsAreEqualValues(5, got) || watch {
					break
				}

				harness.poll(t)
			}

			if watch {
				require.Eventually(t, func() bool {
					got, _ = harness.value("")

					return assert.ObjectsAreEqualValues(5, got)
				}, waitBound, time.Millisecond)
			}

			assert.EqualValues(t, 5, got)
			require.Eventually(t, func() bool { return len(harness.core.Status().FlagSources.Data.Invalid) == 0 },
				waitBound, time.Millisecond)
		})
	}
}
