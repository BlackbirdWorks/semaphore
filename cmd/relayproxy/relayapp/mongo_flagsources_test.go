package relayapp_test

import (
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	mongoDatabase   = "flags"
	mongoUser       = "relay"
	mongoPassword   = "PLANTED-MONGO-PASSWORD-3141"
	mongoURIEnv     = "MONGO_URI"
	mongoCollection = "a"
	mongoFlagKey    = mongoCollection + ".json"
	// plainSectionFile is how the status names the flag files of the flags section.
	plainSectionFile = "the flags section of the bootstrap file"
	promMetricsPath  = "/metrics"
)

// mongoRemote is the flag store of a relay on a collection of the fake MongoDB server: the plain form of the bootstrap
// file (flags.sources) names the collection, and a flag file that the test puts (the YAML of the shared rig, a flag
// file by name flags/<collection>.yaml) is written as one document for each flag, the way GO Feature Flag stores them.
type mongoRemote struct {
	*remoteStore

	srv *mongofake.Server
	env map[string]string
}

func newMongoRemote(t *testing.T) *mongoRemote {
	t.Helper()

	srv := mongofake.New(t)
	srv.Require(mongoUser, mongoPassword)

	uri := "mongodb://" + mongoUser + ":" + mongoPassword + "@" + srv.Host() + "/?authMechanism=PLAIN"

	remote := &mongoRemote{srv: srv, env: map[string]string{mongoURIEnv: uri}}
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

func (r *mongoRemote) options(extra string) *rigOptions {
	return &rigOptions{
		remote: r.remoteStore, plain: plainMongo, extra: extra,
		direct: func(s *store) { s.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(1))) },
		lookupEnv: func(name string) (string, bool) {
			value, ok := r.env[name]

			return value, ok
		},
	}
}

// The relay on a collection: flags served through OFREP, a changed document, a new flag document, an unchanged poll
// that makes no event, and a change stream that was open before a change is told once with the id of the new state.
func TestE2E_RelayMongoSource(t *testing.T) {
	t.Parallel()

	remote := newMongoRemote(t)
	rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
	rig.awaitGeneration(1)

	status, value := rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	observer := dialResume(t, testclient.New(t), rig.url, "", "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, "")

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	// the collection is read again and is the same: no state, no event
	rig.tickRound()
	rig.tickRound()
	assert.Equal(t, state, stateID(t, rig.url, ""), "an unchanged collection makes no state")

	// a changed document
	rig.store.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	told := observer.nextNot(t, state)
	assert.Equal(t, stateID(t, rig.url, ""), told.id, "the stream tells the id of the new state")

	// a new flag document in the collection is served
	rig.store.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(2)+flagYAMLOf("g", 7)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`)

	again := observer.next(t)
	assert.NotEqual(t, told.id, again.id, "the next event is the next change, not a second telling")
	assert.Equal(t, stateID(t, rig.url, ""), again.id)

	// every document deleted: the collection is still there, so the flag file is empty and its flags are gone
	rig.store.put("flags/"+mongoCollection+".yaml", []byte("{}\n"))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, _ = rig.evaluate("")
	assert.Equal(t, http.StatusNotFound, status, "the flag of a deleted document is not served")

	last := observer.next(t)
	assert.NotEqual(t, again.id, last.id)
}

// A collection that the server stops serving (the role is revoked, the server fails, the collection is dropped) keeps
// the flags, the status shows the problem once, and the flags follow when it is back.
func TestE2E_RelayMongoSourceKeepsFlagsWhileTheCollectionIsAway(t *testing.T) {
	t.Parallel()

	tests := []struct {
		away func(r *mongoRemote)
		back func(r *mongoRemote)
		name string
	}{
		{
			name: "the role is revoked",
			away: func(r *mongoRemote) { r.srv.Inject(mongofake.FaultUnauthorized) },
			back: func(r *mongoRemote) { r.srv.Inject(mongofake.FaultNone) },
		},
		{
			name: "the server fails",
			away: func(r *mongoRemote) { r.srv.Inject(mongofake.FaultShutdown) },
			back: func(r *mongoRemote) { r.srv.Inject(mongofake.FaultNone) },
		},
		{
			name: "the connection is lost",
			away: func(r *mongoRemote) { r.srv.Inject(mongofake.FaultDrop) },
			back: func(r *mongoRemote) { r.srv.Inject(mongofake.FaultNone) },
		},
		{
			name: "the collection is dropped and made again",
			away: func(r *mongoRemote) { r.remove("flags/" + mongoCollection + ".yaml") },
			back: func(r *mongoRemote) { r.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(2))) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			remote := newMongoRemote(t)

			runMongoKeptWhileAway(t, remote, func() { tt.away(remote) }, func() { tt.back(remote) })
		})
	}
}

// runMongoKeptWhileAway is runKeptWhileAway for the flag file of the plain form.
func runMongoKeptWhileAway(t *testing.T, remote *mongoRemote, away, back func()) {
	t.Helper()

	rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
	rig.awaitGeneration(1)

	observer := dialResume(t, testclient.New(t), rig.url, "", "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, "")

	rig.store.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.poll()

	told := observer.nextNot(t, state)
	require.Equal(t, stateID(t, rig.url, ""), told.id)

	away()

	file := plainSectionFile

	problem := rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
		_, found := invalid[file]

		return found
	})[file]
	assert.True(t, problem.KeptPrevious)
	assert.Contains(t, problem.Reason, connName+"/"+mongoFlagKey)

	require.True(t, rig.stderr.awaitContains(keptLine), "the log line of the kept flags")

	for range 3 {
		rig.tickRound()
	}

	assert.Equal(t, 1, strings.Count(rig.stderr.String(), keptLine), "one log line for the outage")

	status, value := rig.evaluate("")
	assert.Equal(t, http.StatusOK, status, "the flags are still served")
	assert.InDelta(t, 2, value, 0)

	back()

	rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
		_, found := invalid[file]

		return !found
	})

	rig.store.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(3)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 3, value, 0)

	after := observer.next(t)
	assert.NotEqual(t, told.id, after.id)
	assert.Equal(t, stateID(t, rig.url, ""), after.id)
}

// The password of the URI and nothing of it shows in what the relay prints or serves, also while the server fails.
func TestE2E_RelayMongoSourceNeverShowsThePassword(t *testing.T) {
	t.Parallel()

	remote := newMongoRemote(t)
	rig := startRelay(t, remote.options("evaluation:\n  environment: test\nauth:\n  adminKeys: ["+adminKey+"]\n"))
	rig.awaitGeneration(1)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	remote.srv.Inject(mongofake.FaultShutdown)
	rig.tickRound()

	outputs := make([]string, 0, 5)
	outputs = append(outputs, rig.stderr.String(), rig.stdout.String())

	for _, path := range []string{infoPath, readyPath, promMetricsPath} {
		_, body := get(t, rig.opsURL+path, http.Header{headerAPIKey: {adminKey}})
		outputs = append(outputs, body)
	}

	assert.Contains(t, rig.stderr.String(), "part of the pass failed", "the failure is in the log that is scanned")

	for _, out := range outputs {
		for _, secret := range []string{mongoPassword, "PLANTED-MONGO", mongoUser + ":", remote.srv.Host()} {
			assert.NotContains(t, out, secret)
		}
	}
}

// A flag set file on a file store names the collection as one of its flag files (connection and key), so that flag sets
// with API keys read flags that live in MongoDB.
func TestE2E_RelayMongoFlagFileOfAFlagSetFile(t *testing.T) {
	t.Parallel()

	remote := newMongoRemote(t)
	dir := t.TempDir()

	putMongo := remote.put
	remote.connection = "    type: file\n    path: " + dir + "\n  mongo:\n" +
		"    type: mongodb\n    database: " + mongoDatabase + "\n    uri: {fromEnv: " + mongoURIEnv + "}\n"
	remote.put = func(key string, data []byte) {
		if strings.HasPrefix(key, "flags/") {
			putMongo(key, data)

			return
		}

		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(key)), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), data, 0o600))
	}

	opts := remote.options("evaluation:\n  environment: test\n")
	opts.plain = ""
	opts.direct = func(s *store) {
		s.put(
			"flagsets/tenant.yaml",
			[]byte("apiKeys: ["+tenantKey+"]\nflags:\n  - {connection: mongo, key: "+mongoFlagKey+"}\n"),
		)
		s.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(1)))
	}

	rig := startRelay(t, opts)
	rig.awaitGeneration(1)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	rig.store.put("flags/"+mongoCollection+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.poll()

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)
}
