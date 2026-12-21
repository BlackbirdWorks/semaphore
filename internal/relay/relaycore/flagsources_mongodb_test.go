package relaycore_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// A mongodb connection whose URI the driver refuses or whose read preference is not primary stops the start and names
// the connection and reason, never the URI.
func TestFlagSourcesMongoDB_BuildErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		uri      string
		wantText string
		noHost   bool
	}{
		{
			name:     "invalid URI",
			uri:      "http://user:" + testsecret.Decode("UExBTlRFRA==") + "@h",
			wantText: "mongodb store",
		},
		{
			name:     "secondary read preference",
			uri:      "mongodb://user:" + testsecret.Decode("UExBTlRFRA==") + "@127.0.0.1:1/?readPreference=secondary",
			wantText: "read preference other than primary",
			noHost:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := secretOptions(map[string]string{mongoURIEnv: tt.uri})
			deps := &relaycore.Deps{Secrets: opts}

			doc := "version: 2\nconnections:\n  repo:\n    type: mongodb\n    database: flags\n    uri: {fromEnv: MONGO_URI}\n" +
				"flags:\n  sources:\n    - {connection: repo, key: sets.json}\n"

			_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.Error(t, err)

			buildErr, ok := errors.AsType[*relaycore.BuildError](err)
			require.True(t, ok)
			assert.Equal(t, "connections.repo", buildErr.Path)
			assert.Contains(t, err.Error(), tt.wantText)
			assert.NotContains(t, err.Error(), "PLANTED")

			if tt.noHost {
				assert.NotContains(t, err.Error(), "127.0.0.1")
			}
		})
	}
}

// A mongodb connection that turns the verification of the server certificate off is said once at the start, with
// the name of the connection and nothing of the URI, and /info has the flag; a connection that does not is silent.
func TestFlagSourcesMongoDB_InsecureURI(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{
		mongoURIEnv: "mongodb://user:" + testsecret.Decode("UExBTlRFRA==") + "@127.0.0.1:1/?tls=true",
		"MONGO_OK":  "mongodb://user:" + testsecret.Decode("UExBTlRFRA==") + "@127.0.0.1:1/?tls=true",
	})
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	deps := &relaycore.Deps{Secrets: opts, Logger: logger}

	doc := "version: 2\nconnections:\n  weak:\n    type: mongodb\n    database: flags\n    uri: {fromEnv: MONGO_URI}\n" +
		"    tls: {insecureSkipVerify: true}\n" +
		"  sound:\n    type: mongodb\n    database: flags\n    uri: {fromEnv: MONGO_OK}\n" +
		"flags:\n  sources:\n    - {connection: weak, key: sets.json}\n    - {connection: sound, key: more.json}\n"

	core, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = core.Shutdown(context.WithoutCancel(t.Context())) })

	warned := logs.FilterMessageSnippet("skips the verification").All()
	require.Len(t, warned, 1)
	assert.Equal(t, "weak", warned[0].ContextMap()["connection"])

	for _, one := range logs.All() {
		assert.NotContains(t, one.Message, "PLANTED")
		assert.NotContains(t, fmt.Sprint(one.ContextMap()), "PLANTED")
	}

	got := map[string]bool{}
	for _, watch := range core.Status().MongoDBWatches {
		got[watch.Connection] = watch.InsecureTLS
	}

	assert.Equal(t, map[string]bool{"weak": true, "sound": false}, got)
}

// A URI that turns the verification of the server certificate off is refused: the error names the connection and the
// option, and holds nothing of the URI.
func TestFlagSourcesMongoDB_InsecureURIRefused(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{
		mongoURIEnv: "mongodb://user:" + testsecret.Decode("UExBTlRFRA==") + "@127.0.0.1:1/?tls=true&tlsInsecure=true",
	})
	doc := "version: 2\nconnections:\n  weak:\n    type: mongodb\n    database: flags\n    uri: {fromEnv: MONGO_URI}\n" +
		"flags:\n  sources:\n    - {connection: weak, key: sets.json}\n"

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), &relaycore.Deps{Secrets: opts})
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.weak", buildErr.Path)
	assert.Contains(t, err.Error(), "tls.insecureSkipVerify")
	assert.NotContains(t, err.Error(), "PLANTED")
	assert.NotContains(t, err.Error(), "127.0.0.1")
}

// A mongodb connection that only the segments use (no flag source names it) is checked like any other: the option
// that turns the verification of the server certificate off is said once, with the name of the connection and
// nothing of the URI.
func TestFlagSourcesMongoDB_InsecureURIOfASegmentConnection(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{
		mongoURIEnv: "mongodb://user:" + testsecret.Decode("UExBTlRFRA==") + "@127.0.0.1:1/?tls=true",
	})
	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	deps := &relaycore.Deps{Secrets: opts, Logger: logger}

	doc := "version: 2\nconnections:\n  segonly:\n    type: mongodb\n    database: flags\n" +
		"    uri: {fromEnv: MONGO_URI}\n    tls: {insecureSkipVerify: true}\n" +
		"  files: {type: file, path: " + t.TempDir() + "}\n" +
		quietTail("    - {connection: files, prefix: flagsets/}\n", "")

	core, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = core.Shutdown(context.WithoutCancel(t.Context())) })

	warned := logs.FilterMessageSnippet("skips the verification").All()
	require.Len(t, warned, 1)
	assert.Equal(t, "segonly", warned[0].ContextMap()["connection"])

	for _, one := range logs.All() {
		assert.NotContains(t, one.Message, "PLANTED")
		assert.NotContains(t, fmt.Sprint(one.ContextMap()), "PLANTED")
		assert.NotContains(t, fmt.Sprint(one.ContextMap()), "127.0.0.1")
	}
}

// A mongodb connection whose collection opted in (the index of the update time) is listed by /info with its file; a
// collection without the index is read as before and is not listed. Without the registration of the store as an
// incremental one, the status would list neither.
func TestFlagSourcesMongoDB_IncrementalStatus(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := mongofake.NewInMemory(t)
		srv.SetClock(1_800_000_000_000)
		srv.AddIndex("flags", "sets", "semaphore_updated_at", bson.D{{Key: fieldUpdated, Value: 1}})

		definition := append(flagDoc(7), bson.E{Key: fieldUpdated, Value: bson.DateTime(1_799_999_000_000)})

		srv.Set("flags", "sets", definition)
		srv.Set("flags", "plain", definition)
		srv.AddIndex("flags", "bare", "semaphore_updated_at", bson.D{{Key: fieldUpdated, Value: 1}})
		srv.Set("flags", "bare", flagDoc(7))

		opts := secretOptions(map[string]string{mongoURIEnv: srv.URI()})
		doc := "version: 2\nconnections:\n  repo:\n    type: mongodb\n    database: flags\n    uri: {fromEnv: MONGO_URI}\n" +
			"flags:\n  sources:\n    - {connection: repo, key: sets.json}\n    - {connection: repo, key: plain.json}\n" +
			"    - {connection: repo, key: bare.json}\n" +
			"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

		harness := startFlags(t, doc, opts, &flagStore{
			bubble: true,
			tune:   func(deps *relaycore.Deps) { deps.MongoDialer = srv.DialContext },
		})
		harness.awaitGeneration(t, 1)

		incremental := harness.core.Status().Incremental
		require.Len(t, incremental, 1)
		assert.Equal(t, "repo", incremental[0].Connection)
		require.Len(t, incremental[0].Files, 2, "the collection without the index is not an incremental file")
		assert.Equal(t, "bare", incremental[0].Files[0].File)
		assert.Equal(t, "documentsWithoutUpdateTime", incremental[0].Files[0].Reason, "a document has no update time")
		assert.Equal(t, "sets", incremental[0].Files[1].File)
		assert.Empty(t, incremental[0].Files[1].Reason, "a file read by deltas has no reason")
		assert.True(t, incremental[0].Files[1].StoreClockSupplied)
	})
}
