//go:build docker

package mongostore_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
)

// goffDocument is a document as GO Feature Flag stores a flag: a flag field with the name and the definition around it.
func goffDocument(name string, rest ...bson.E) bson.D {
	return append(bson.D{{Key: "flag", Value: name}}, rest...)
}

// The tests share one server (a container takes seconds to start); each test works in a collection of its own, and the
// users it needs have the test name.
func TestMongoStore_RealServer(t *testing.T) {
	server := startMongo(t)

	reader := server.createUser(t, "reader", "reader-pw", readRole())

	t.Run("a GOFF-shaped collection loads, and is what the retriever of GO Feature Flag reads", func(t *testing.T) {
		t.Parallel()

		server.insert(t, "goff", goffDocument("zeta", bson.E{Key: "variations", Value: bson.D{{Key: "on", Value: true}}},
			bson.E{Key: "targeting", Value: bson.A{bson.D{{Key: "query", Value: `key eq "x"`}, {Key: "variation", Value: "on"}}}},
			bson.E{Key: "defaultRule", Value: bson.D{{Key: "variation", Value: "on"}}}),
			goffDocument("alpha", bson.E{Key: "percentage", Value: 12.5}, bson.E{Key: "count", Value: int32(3)},
				bson.E{Key: "big", Value: int64(1) << 40}, bson.E{Key: "off", Value: false}))

		obj, err := read(t.Context(), server.store(t, reader, nil), "goff.json", "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"alpha":{"percentage":12.5,"count":3,"big":1099511627776,"off":false},`+
			`"zeta":{"variations":{"on":true},"targeting":[{"query":"key eq \"x\"","variation":"on"}],`+
			`"defaultRule":{"variation":"on"}}}`, string(obj.Bytes))

		// the retriever of GO Feature Flag gives the same flags, with the _id of each document in the definition
		old := &mongodbretriever.Retriever{URI: reader, Database: flagsDB, Collection: "goff"}
		require.NoError(t, old.Init(t.Context(), nilguard.Discard()))

		t.Cleanup(func() { _ = old.Shutdown(t.Context()) })

		theirs, err := old.Retrieve(t.Context())
		require.NoError(t, err)

		var flags map[string]map[string]any

		require.NoError(t, json.Unmarshal(theirs, &flags))

		for _, definition := range flags {
			assert.Contains(t, definition, "_id")
			delete(definition, "_id")
		}

		stripped, err := json.Marshal(flags)
		require.NoError(t, err)
		assert.JSONEq(t, string(stripped), string(obj.Bytes))
	})

	t.Run("a changed document gives a new ETag, an unchanged collection is not modified", func(t *testing.T) {
		t.Parallel()

		store := server.store(t, reader, nil)
		server.insert(t, "changes", goffDocument("a", bson.E{Key: "v", Value: 1}))

		first, err := read(t.Context(), store, "changes.json", "")
		require.NoError(t, err)

		_, err = read(t.Context(), store, "changes.json", first.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified)

		_, err = server.admin.Database(flagsDB).Collection("changes").UpdateOne(t.Context(),
			bson.D{{Key: "flag", Value: "a"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: 2}}}})
		require.NoError(t, err)

		next, err := read(t.Context(), store, "changes.json", first.ETag)
		require.NoError(t, err)
		assert.NotEqual(t, first.ETag, next.ETag)
		assert.JSONEq(t, `{"a":{"v":2}}`, string(next.Bytes))
	})

	t.Run("the document with the greatest _id wins, documents without a flag name are left out", func(t *testing.T) {
		t.Parallel()

		server.insert(t, "dups",
			goffDocument("a", bson.E{Key: "v", Value: "first"}), bson.D{{Key: "no", Value: "name"}},
			bson.D{{Key: "flag", Value: 7}}, goffDocument("a", bson.E{Key: "v", Value: "second"}))

		logger, logs := capturedLogger()
		store := server.store(t, reader, func(cfg *mongostore.Config) { cfg.Logger = logger })

		obj, err := read(t.Context(), store, "dups.json", "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{"v":"second"}}`, string(obj.Bytes), "ObjectIds grow: the later insert wins")
		assert.Contains(t, logs.String(), `"documents":2`)
		assert.Contains(t, logs.String(), `"replaced":1`)
	})

	t.Run("a collection of many batches is read whole", func(t *testing.T) {
		t.Parallel()

		docs := make([]any, 0, 600)
		for i := range 600 {
			docs = append(docs, goffDocument(fmt.Sprintf("flag-%03d", i), bson.E{Key: "n", Value: i}))
		}

		server.insert(t, "many", docs...)

		obj, err := read(t.Context(), server.store(t, reader, nil), "many.json", "")
		require.NoError(t, err)
		assert.Equal(t, 600, strings.Count(string(obj.Bytes), `"n":`))
	})

	t.Run("a collection that is not there is not found, an empty one is the empty flag set", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, server.admin.Database(flagsDB).CreateCollection(t.Context(), "empty"))

		store := server.store(t, reader, nil)

		_, err := read(t.Context(), store, "not-there.json", "")
		require.ErrorIs(t, err, objectstore.ErrNotFound)

		obj, err := read(t.Context(), store, "empty.json", "")
		require.NoError(t, err)
		assert.Equal(t, "{}", string(obj.Bytes))
	})

	t.Run("a role that can only find in one collection reads it, empty or not, and not another", func(t *testing.T) {
		t.Parallel()

		server.insert(t, "only", goffDocument("a"))
		server.insert(t, "other", goffDocument("b"))
		require.NoError(t, server.admin.Database(flagsDB).CreateCollection(t.Context(), "only-empty"))

		server.run(t, flagsDB, bson.D{{Key: "createRole", Value: "find-only"}, {Key: "roles", Value: bson.A{}}, {
			Key: "privileges", Value: bson.A{
				bson.D{
					{Key: "resource", Value: bson.D{{Key: "db", Value: flagsDB}, {Key: "collection", Value: "only"}}},
					{Key: "actions", Value: bson.A{"find"}},
				},
				bson.D{
					{Key: "resource", Value: bson.D{{Key: "db", Value: flagsDB}, {Key: "collection", Value: "only-empty"}}},
					{Key: "actions", Value: bson.A{"find"}},
				},
			},
		}})

		uri := server.createUser(t, "finder", "finder-pw", bson.A{bson.D{{Key: "role", Value: "find-only"}, {Key: "db", Value: flagsDB}}})
		store := server.store(t, uri, nil)

		obj, err := read(t.Context(), store, "only.json", "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{}}`, string(obj.Bytes))

		empty, err := read(t.Context(), store, "only-empty.json", "")
		require.NoError(t, err, "the check of an empty collection needs no privilege but the find")
		assert.Equal(t, "{}", string(empty.Bytes))

		_, err = read(t.Context(), store, "other.json", "")
		assertDenied(t, err)
	})

	t.Run("a role that is revoked is denied at the next read, and back when it is granted again", func(t *testing.T) {
		t.Parallel()

		server.insert(t, "revoke", goffDocument("a"))

		uri := server.createUser(t, "revoked", "revoked-pw", readRole())
		store := server.store(t, uri, nil)

		held, err := read(t.Context(), store, "revoke.json", "")
		require.NoError(t, err)

		server.run(t, flagsDB, bson.D{{Key: "revokeRolesFromUser", Value: "revoked"}, {Key: "roles", Value: readRole()}})

		for _, etag := range []string{"", held.ETag} {
			_, err = read(t.Context(), store, "revoke.json", etag)
			assertDenied(t, err)
		}

		server.run(t, flagsDB, bson.D{{Key: "grantRolesToUser", Value: "revoked"}, {Key: "roles", Value: readRole()}})

		_, err = read(t.Context(), store, "revoke.json", held.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified, "the flags did not change while the role was away")
	})

	t.Run("a wrong password and an unknown user are denied, and nothing of the URI is in the error", func(t *testing.T) {
		t.Parallel()

		server.insert(t, "login", goffDocument("a"))

		for name, uri := range map[string]string{
			"wrong password": userURI(server.host, "reader", "wrong-"+rootPassword, flagsDB),
			"unknown user":   userURI(server.host, "nobody-"+rootPassword, "x", flagsDB),
		} {
			_, err := read(t.Context(), server.store(t, uri, nil), "login.json", "")
			assertDenied(t, err)
			assert.NotContains(t, err.Error(), rootPassword, name)
			assert.NotContains(t, err.Error(), server.host, name)
		}
	})

	t.Run("the commands of a read have client spans that hold no document, filter, user or password", func(t *testing.T) {
		t.Parallel()

		const marker = "planted-document-text-6d2a"

		server.insert(t, "spans", goffDocument("a", bson.E{Key: "note", Value: marker}))

		exporter, providers, provider := recorded()
		store := server.store(t, reader, func(cfg *mongostore.Config) { cfg.Tracing = providers })

		ctx, parent := provider.Tracer("test").Start(t.Context(), "poll")
		_, err := read(ctx, store, "spans.json", "")
		parent.End()
		require.NoError(t, err)

		var found bool

		for _, span := range exporter.GetSpans() {
			if span.Name == "spans.find" {
				found = true
			}

			for _, forbidden := range []string{marker, "reader-pw", "filter", "mongodb://"} {
				assert.NotContains(t, everyText(span), forbidden, span.Name)
			}
		}

		assert.True(t, found, "a span for the find")
	})
}

// assertDenied checks a failed read that a retry does not fix.
func assertDenied(t *testing.T, err error) {
	t.Helper()

	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok, "%T %v", err, err)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.False(t, fetch.Retryable)
}
