//go:build docker

package mongostore_test

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
)

// goffDocument is a document as GO Feature Flag stores a flag: a flag field with the name and the definition around it.
func goffDocument(name string, rest ...bson.E) bson.D {
	return append(bson.D{{Key: fieldFlag, Value: name}}, rest...)
}

// The tests share one server (a container takes seconds to start); each scenario works in collections of its own, and
// the users it needs have a name of their own.
func TestMongoStore_RealServer(t *testing.T) {
	t.Parallel()

	server := startMongo(t)

	reader := server.createUser(t, "reader", "reader-pw", readRole())

	scenarios := []struct {
		run  func(t *testing.T, server *realMongo, reader string)
		name string
	}{
		{name: "a GOFF-shaped collection loads, and is what the retriever of GO Feature Flag reads", run: scenarioGoff},
		{name: "a changed document gives a new ETag, an unchanged collection is not modified", run: scenarioChanged},
		{name: "the greatest _id wins, documents without a flag name are left out", run: scenarioDuplicates},
		{name: "a collection of many batches is read whole", run: scenarioManyBatches},
		{name: "a collection that is not there is not found, an empty one is the empty flag set", run: scenarioMissing},
		{name: "a role that can only find in one collection reads it and no other", run: scenarioFindOnly},
		{name: "a role that is revoked is denied at the next read, and back when it is granted", run: scenarioRevoked},
		{name: "a wrong password and an unknown user are denied", run: scenarioWrongLogin},
		{name: "the commands of a read have client spans that hold no document or secret", run: scenarioSpans},
	}

	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			scenario.run(t, server, reader)
		})
	}
}

func scenarioGoff(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	server.insert(t, "goff",
		goffDocument("zeta",
			bson.E{Key: fieldVariations, Value: bson.D{{Key: "on", Value: true}}},
			bson.E{Key: "targeting", Value: bson.A{
				bson.D{{Key: "query", Value: `key eq "x"`}, {Key: fieldVariation, Value: "on"}},
			}},
			bson.E{Key: "defaultRule", Value: bson.D{{Key: fieldVariation, Value: "on"}}},
		),
		goffDocument("alpha", bson.E{Key: "percentage", Value: 12.5}, bson.E{Key: "count", Value: int32(3)},
			bson.E{Key: "big", Value: int64(1) << 40}, bson.E{Key: "off", Value: false}),
	)

	obj, err := read(t.Context(), storeOn(t, reader, nil), "goff.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":{"percentage":12.5,"count":3,"big":1099511627776,"off":false},`+
		`"zeta":{"variations":{"on":true},"targeting":[{"query":"key eq \"x\"","variation":"on"}],`+
		`"defaultRule":{"variation":"on"}}}`, string(obj.Bytes))

	// the retriever of GO Feature Flag gives the same flags, with the _id of each document in the definition
	old := &mongodbretriever.Retriever{URI: reader, Database: database, Collection: "goff"}
	require.NoError(t, old.Init(logctx.With(t.Context(), nilguard.Discard()), nil))

	t.Cleanup(func() { _ = old.Shutdown(t.Context()) })

	theirs, err := old.Retrieve(t.Context())
	require.NoError(t, err)

	var flags map[string]map[string]any

	require.NoError(t, jsonv2.Unmarshal(theirs, &flags, jsonkit.Lenient()))

	for _, definition := range flags {
		assert.Contains(t, definition, fieldID)
		delete(definition, fieldID)
	}

	stripped, err := jsonv2.Marshal(flags, jsonkit.Wire())
	require.NoError(t, err)
	assert.JSONEq(t, string(stripped), string(obj.Bytes))
}

func scenarioChanged(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	store := storeOn(t, reader, nil)
	server.insert(t, "changes", goffDocument("a", bson.E{Key: "v", Value: 1}))

	first, err := read(t.Context(), store, "changes.json", "")
	require.NoError(t, err)

	_, err = read(t.Context(), store, "changes.json", first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	_, err = server.admin.Database(database).Collection("changes").UpdateOne(t.Context(),
		bson.D{{Key: fieldFlag, Value: "a"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: 2}}}})
	require.NoError(t, err)

	next, err := read(t.Context(), store, "changes.json", first.ETag)
	require.NoError(t, err)
	assert.NotEqual(t, first.ETag, next.ETag)
	assert.JSONEq(t, `{"a":{"v":2}}`, string(next.Bytes))
}

func scenarioDuplicates(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	server.insert(t, "dups",
		goffDocument("a", bson.E{Key: "v", Value: "first"}), bson.D{{Key: "no", Value: "name"}},
		bson.D{{Key: fieldFlag, Value: 7}}, goffDocument("a", bson.E{Key: "v", Value: "second"}))

	logger, logs := capturedLogger()
	store := storeOn(t, reader, func(cfg *mongostore.Config) { cfg.Logger = logger })

	obj, err := read(t.Context(), store, "dups.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"second"}}`, string(obj.Bytes), "ObjectIds grow: the later insert wins")
	assert.Contains(t, logs.String(), `"documents":2`)
	assert.Contains(t, logs.String(), `"replaced":1`)

	// the greater _id is stored first: the find sorts by _id, so it is still the one that is used
	server.insert(t, "dupsbyid",
		bson.D{{Key: "_id", Value: 2}, {Key: fieldFlag, Value: "a"}, {Key: "v", Value: "later"}},
		bson.D{{Key: "_id", Value: 1}, {Key: fieldFlag, Value: "a"}, {Key: "v", Value: "earlier"}})

	obj, err = read(t.Context(), store, "dupsbyid.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"v":"later"}}`, string(obj.Bytes), "the greatest _id wins, not the last stored")
}

func scenarioManyBatches(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	docs := make([]any, 0, 600)
	for i := range 600 {
		docs = append(docs, goffDocument(fmt.Sprintf("flag-%03d", i), bson.E{Key: "n", Value: i}))
	}

	server.insert(t, "many", docs...)

	obj, err := read(t.Context(), storeOn(t, reader, nil), "many.json", "")
	require.NoError(t, err)
	assert.Equal(t, 600, strings.Count(string(obj.Bytes), `"n":`))
}

func scenarioMissing(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	require.NoError(t, server.admin.Database(database).CreateCollection(t.Context(), "empty"))

	store := storeOn(t, reader, nil)

	_, err := read(t.Context(), store, "not-there.json", "")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	obj, err := read(t.Context(), store, "empty.json", "")
	require.NoError(t, err)
	assert.Equal(t, "{}", string(obj.Bytes))
}

// privilege is the find action on one collection of the database of the tests.
func privilege(collectionName string) bson.D {
	return bson.D{
		{Key: "resource", Value: bson.D{{Key: "db", Value: database}, {Key: "collection", Value: collectionName}}},
		{Key: "actions", Value: bson.A{"find"}},
	}
}

func scenarioFindOnly(t *testing.T, server *realMongo, _ string) {
	t.Helper()

	server.insert(t, "only", goffDocument("a"))
	server.insert(t, "other", goffDocument("b"))
	require.NoError(t, server.admin.Database(database).CreateCollection(t.Context(), "only-empty"))

	server.run(t, bson.D{
		{Key: "createRole", Value: "find-only"},
		{Key: rolesField, Value: bson.A{}},
		{Key: "privileges", Value: bson.A{privilege("only"), privilege("only-empty")}},
	})

	uri := server.createUser(t, "finder", "finder-pw",
		bson.A{bson.D{{Key: "role", Value: "find-only"}, {Key: "db", Value: database}}})
	store := storeOn(t, uri, nil)

	obj, err := read(t.Context(), store, "only.json", "")
	require.NoError(t, err)
	assert.JSONEq(t, wantOneFlag, string(obj.Bytes))

	empty, err := read(t.Context(), store, "only-empty.json", "")
	require.NoError(t, err, "the check of an empty collection needs no privilege but the find")
	assert.Equal(t, "{}", string(empty.Bytes))

	_, err = read(t.Context(), store, "other.json", "")
	assertDenied(t, err)
}

func scenarioRevoked(t *testing.T, server *realMongo, _ string) {
	t.Helper()

	server.insert(t, "revoke", goffDocument("a"))

	uri := server.createUser(t, "revoked", "revoked-pw", readRole())
	store := storeOn(t, uri, nil)

	held, err := read(t.Context(), store, "revoke.json", "")
	require.NoError(t, err)

	server.run(t, bson.D{{Key: "revokeRolesFromUser", Value: "revoked"}, {Key: rolesField, Value: readRole()}})

	for _, etag := range []string{"", held.ETag} {
		_, err = read(t.Context(), store, "revoke.json", etag)
		assertDenied(t, err)
	}

	server.run(t, bson.D{{Key: "grantRolesToUser", Value: "revoked"}, {Key: rolesField, Value: readRole()}})

	_, err = read(t.Context(), store, "revoke.json", held.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the flags did not change while the role was away")
}

func scenarioWrongLogin(t *testing.T, server *realMongo, _ string) {
	t.Helper()

	server.insert(t, "login", goffDocument("a"))

	for name, uri := range map[string]string{
		"wrong password": userURI(server.host, "reader", "wrong-"+rootPassword, database),
		"unknown user":   userURI(server.host, "nobody-"+rootPassword, "x", database),
	} {
		_, err := read(t.Context(), storeOn(t, uri, nil), "login.json", "")
		assertDenied(t, err)
		assert.NotContains(t, err.Error(), rootPassword, name)
		assert.NotContains(t, err.Error(), server.host, name)
	}
}

func scenarioSpans(t *testing.T, server *realMongo, reader string) {
	t.Helper()

	const marker = "planted-document-text-6d2a"

	server.insert(t, "spans", goffDocument("a", bson.E{Key: "note", Value: marker}))

	exporter, providers, provider := recorded()
	store := storeOn(t, reader, func(cfg *mongostore.Config) { cfg.Tracing = providers })

	ctx, parent := provider.Tracer("test").Start(t.Context(), "poll")
	_, err := read(ctx, store, "spans.json", "")

	parent.End()
	require.NoError(t, err)

	var found bool

	for _, span := range spansOf(exporter) {
		if span.Name == "spans.find" {
			found = true
		}

		for _, forbidden := range []string{marker, "reader-pw", "filter", "mongodb://"} {
			assert.NotContains(t, everyText(span), forbidden, span.Name)
		}
	}

	assert.True(t, found, "a span for the find")
}

// assertDenied checks a failed read that a retry does not fix.
func assertDenied(t *testing.T, err error) {
	t.Helper()

	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok, "%T %v", err, err)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.False(t, fetch.Retryable)
}
