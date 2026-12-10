package relayapp_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	mongoDatabase   = "flags"
	mongoUser       = "relay"
	mongoURIEnv     = "MONGO_URI"
	mongoCollection = "a"
	mongoFlagKey    = mongoCollection + ".json"
	// plainSectionFile is how the status names the flag files of the flags section.
	plainSectionFile = "the flags section of the bootstrap file"
	promMetricsPath  = "/metrics"
)

// newMongoRemote is the flag store of a relay on a collection of the fake MongoDB server, written as one document for
// each flag.
func newMongoRemote(t *testing.T) *docRemote {
	t.Helper()

	srv := mongofake.New(t)
	srv.Require(mongoUser, mongoPassword())

	uri := "mongodb://" + mongoUser + ":" + mongoPassword() + "@" + srv.Host() + "/?authMechanism=PLAIN"

	remote := &docRemote{
		env:      map[string]string{mongoURIEnv: uri},
		flagFile: "flags/" + mongoCollection + ".yaml",
		flagKey:  mongoFlagKey,
		plain:    plainMongo,
		secrets:  []string{mongoPassword(), "PLANTED-MONGO", mongoUser + ":", srv.Host()},
		faults: docFaults{
			revoke:   func() { srv.Inject(mongofake.FaultUnauthorized) },
			shutdown: func() { srv.Inject(mongofake.FaultShutdown) },
			drop:     func() { srv.Inject(mongofake.FaultDrop) },
			none:     func() { srv.Inject(mongofake.FaultNone) },
		},
	}
	remote.remoteStore = &remoteStore{
		connection: "    type: mongodb\n    database: " + mongoDatabase + "\n    uri: {fromEnv: " + mongoURIEnv + "}\n" +
			"    maxRequestsPerSecond: 50\n",
		put: func(key string, data []byte) {
			collection, ok := strings.CutPrefix(key, "flags/")
			require.True(t, ok, key)

			var flags map[string]map[string]any

			require.NoError(t, yaml.Unmarshal(data, &flags))

			docs := make([]bson.D, 0, len(flags))

			for i, name := range slices.Sorted(mapsKeys(flags)) {
				doc := make(bson.D, 0, 2+len(flags[name]))
				doc = append(doc, bson.E{Key: "_id", Value: i + 1}, bson.E{Key: "flag", Value: name})

				for _, field := range slices.Sorted(mapsKeys(flags[name])) {
					doc = append(doc, bson.E{Key: field, Value: flags[name][field]})
				}

				docs = append(docs, doc)
			}

			srv.Set(mongoDatabase, strings.TrimSuffix(collection, ".yaml"), docs...)
		},
		remove: func(key string) {
			srv.Drop(mongoDatabase, strings.TrimSuffix(strings.TrimPrefix(key, "flags/"), ".yaml"))
		},
	}

	return remote
}

func mapsKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range m {
			if !yield(key) {
				return
			}
		}
	}
}

// plainMongo is the flags section of the bootstrap file for the collection.
const plainMongo = "flags:\n  sources:\n    - {connection: " + connName + ", key: " + mongoFlagKey + "}\n"

func mongoPassword() string {
	return testsecret.Decode("UExBTlRFRC1NT05HTy1QQVNTV09SRC0zMTQx")
}
