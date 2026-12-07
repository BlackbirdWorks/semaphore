package mongostore_test

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	fieldUpdatedAt = "updatedAt"
	fieldNote      = "note"
	keyInc         = "inc.json"
	serverNow      = int64(1_800_000_000_000)
	findCommand    = "find flags.flags"
	aggregate      = "aggregate flags.flags"
	msgGone        = "is gone; every pass reads the whole collection"
	msgBare        = "a document has no Date updatedAt"
	msgStale       = "are not kept current"
	msgReadyAt     = "exists; reads only the documents changed"
)

// stamped is a flag document with its update time, in UTC milliseconds.
func stamped(id int, name string, ms int64) bson.D {
	return flagDoc(id, name, bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(ms)})
}

func (e *deltaEnv) loggedStore(t *testing.T) (*mongostore.Store, *lockedBuffer) {
	t.Helper()

	logger, out := capturedLogger()

	return storeOn(t, e.srv.URI(), func(cfg *mongostore.Config) {
		cfg.Timing = deltaset.Config{Elapsed: e.now}
		cfg.Logger = logger
	}), out
}

// causeOf is the Cause that Stats gives for the one listed file: why it is read in full at every pass, empty when it is
// read by deltas.
func causeOf(t *testing.T, store *mongostore.Store) deltaset.Cause {
	t.Helper()

	all := store.Stats()
	require.Len(t, all, 1)

	return all[0].Cause
}

func statsOf(t *testing.T, store *mongostore.Store) deltaset.Stats {
	t.Helper()

	all := store.Stats()
	require.Len(t, all, 1)

	return all[0].Stats
}

// TestMongoStore_Get_NoIndex: a collection without the index behaves as before the feature: the served bytes, the
// date in updatedAt as part of the definition, one find per pass, no line, and not listed in the state of the files.
func TestMongoStore_Get_NoIndex(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.DropIndex(database, collection, indexName)
	env.srv.Set(
		database,
		collection,
		flagDoc(1, "a"),
		flagDoc(
			2,
			"b",
			bson.E{Key: fieldNote, Value: "x"},
			bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow)},
		),
	)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{"note":"x","updatedAt":"2027-01-15T08:00:00Z"}}`, string(first.Bytes),
		"a Date updatedAt stays in the definition")
	assert.Equal(t, sha256Hex(string(first.Bytes)), first.ETag)
	assert.True(t, first.Modified.IsZero())

	for range 19 {
		_, err = read(t.Context(), store, keyFlags, first.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified)
	}

	commands := env.srv.Commands()
	require.Len(t, commands, 21, "the refused probe once, then one find per pass")
	assert.Equal(t, []string{aggregate, findCommand}, commands[:2])

	for _, command := range commands[2:] {
		assert.Equal(t, findCommand, command)
	}

	assert.Empty(t, out.String(), "nothing is logged for a collection that did not opt in")
	assert.Empty(t, store.Stats(), "not listed: it is no incremental file")

	// the refusal is asked again once in a backstop interval, and a created index is picked up then
	env.srv.AddIndex(database, collection, indexName, bson.D{{Key: fieldUpdatedAt, Value: 1}})
	env.advance(11 * time.Minute)

	_, err = read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(out.String(), msgReadyAt))
	require.Len(t, store.Stats(), 1)
}

func TestMongoStore_Get_UpdatedAt(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000), stamped(2, "b", serverNow-2000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, wantTwoFlags, string(first.Bytes), "updatedAt is no part of the definition")
	assert.Equal(t, time.UnixMilli(serverNow-1000).UTC(), first.Modified)
	assert.Equal(t, []string{aggregate, findCommand}, env.srv.Commands(), "the full read asks the clock once")

	for range 9 {
		_, err = read(t.Context(), store, keyFlags, first.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified)
	}

	commands := env.srv.Commands()
	require.Len(t, commands, 11, "an idle delta pass is one command")

	for _, command := range commands[2:] {
		assert.Equal(t, aggregate, command)
	}

	stats := statsOf(t, store)
	assert.Equal(t, 1, stats.FullPasses)
	assert.Equal(t, 9, stats.DeltaPasses)
	assert.True(t, stats.StoreNowSupplied)
	assert.Equal(t, 1, strings.Count(out.String(), msgReadyAt))
}

const wantTwoFlags = `{"a":{},"b":{}}`

func TestMongoStore_Get_Changes(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000), stamped(2, "b", serverNow-2000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	// a delete and an insert in one interval: the count of the server says a flag is gone
	env.srv.Remove(database, collection, 1)
	env.srv.Upsert(database, collection, stamped(3, "c", serverNow-500))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"b":{},"c":{}}`, string(second.Bytes))
	assert.Equal(t, 2, statsOf(t, store).FullPasses, "a count that disagrees reads in full in the same pass")

	// an update is read by the delta alone
	env.srv.Upsert(
		database,
		collection,
		flagDoc(
			3,
			"c",
			bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 100)},
			bson.E{Key: fieldNote, Value: 1},
		),
	)

	third, err := read(t.Context(), store, keyFlags, second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"b":{},"c":{"note":1}}`, string(third.Bytes))
	assert.Equal(t, 2, statsOf(t, store).FullPasses)
	assert.Equal(t, 1, statsOf(t, store).DeltaPasses)
}

func TestMongoStore_Get_UpdateWithoutStamp(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	old := serverNow - int64(time.Hour/time.Millisecond)
	env.srv.Set(database, collection, stamped(1, "a", old), stamped(2, "b", serverNow-1000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Empty(t, causeOf(t, store), "a file read by deltas has no cause")

	// the content changes and the stamp does not: no delta can see it
	env.srv.Upsert(database, collection,
		flagDoc(1, "a", bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(old)}, bson.E{Key: fieldNote, Value: 1}))

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// the backstop full read finds it, and says so once
	env.advance(11 * time.Minute)

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":1},"b":{}}`, string(second.Bytes))
	assert.Equal(t, 1, strings.Count(out.String(), msgStale))
	assert.Equal(t, deltaset.CauseStaleUpdateTimes, causeOf(t, store))

	// until a quiet interval has passed every pass is a full read
	_, err = read(t.Context(), store, keyFlags, second.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 3, statsOf(t, store).FullPasses)
	assert.True(t, statsOf(t, store).DeltaUnavailable)

	env.advance(11 * time.Minute)

	_, err = read(t.Context(), store, keyFlags, second.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Contains(t, out.String(), "update times are kept current again")
	assert.Empty(t, causeOf(t, store), "the cause is gone with the state")

	_, err = read(t.Context(), store, keyFlags, second.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 2, statsOf(t, store).DeltaPasses, "deltas are read again")
}

func TestMongoStore_Get_OptIn(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, flagDoc(1, "a"), stamped(2, "b", serverNow-1000))

	obj, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(out.String(), msgBare), "a document without updatedAt is one WARN")

	_, err = read(t.Context(), store, keyFlags, obj.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 1, strings.Count(out.String(), msgBare), "and says it once")
	assert.Zero(t, statsOf(t, store).DeltaPasses)

	// the writer stamps the last document: the next pass reads in full and finds the collection ready
	env.srv.Upsert(database, collection, stamped(1, "a", serverNow-500))

	_, err = read(t.Context(), store, keyFlags, obj.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Contains(t, out.String(), "every document has a Date updatedAt and each name is used once")

	before := len(env.srv.Commands())

	_, err = read(t.Context(), store, keyFlags, obj.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Len(t, env.srv.Commands(), before+1)
	assert.Equal(t, 1, statsOf(t, store).DeltaPasses)

	// a document without updatedAt is written to the opted-in collection: the count disagrees, the full read shows it
	env.srv.Upsert(database, collection, flagDoc(3, "c"))

	got, err := read(t.Context(), store, keyFlags, obj.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{},"c":{}}`, string(got.Bytes))
	assert.Equal(t, 2, strings.Count(out.String(), msgBare))
}

func TestMongoStore_Get_FacetTooLarge(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	env.srv.SetMaxDocument(10)
	env.srv.Upsert(database, collection, stamped(2, "b", serverNow-500))

	got, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err, "a delta the server cannot answer is a full read, not a failed pass")
	assert.JSONEq(t, `{"a":{},"b":{}}`, string(got.Bytes))
	assert.Equal(t, 2, statsOf(t, store).FullPasses)
}

func TestMongoStore_Get_FailedCommandKeepsServing(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	env.srv.Inject(mongofake.FaultError)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.Error(t, err)

	env.srv.Inject(mongofake.FaultNone)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the last good state is kept")
}

func TestMongoStore_Retain(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(
		database,
		collection,
		stamped(1, "a", serverNow-10),
		flagDoc(
			2,
			"bad",
			bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 9)},
			bson.E{Key: "v", Value: nan()},
		),
	)
	env.srv.Set(database, contractOther, stamped(1, "b", serverNow-10))

	for _, key := range []string{keyFlags, contractOther + ".json"} {
		_, err := read(t.Context(), store, key, "")
		require.NoError(t, err)
	}

	require.Len(t, store.Stats(), 2)

	store.Retain([]string{"nonsense", "other.json"})

	got := store.Stats()
	require.Len(t, got, 1)
	assert.Equal(t, contractOther, got[0].Key)
}

func TestMongoStore_Get_UnreadableDocument(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(
		database,
		collection,
		stamped(1, "a", serverNow-1000),
		flagDoc(
			2,
			"bad",
			bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 900)},
			bson.E{Key: "v", Value: nan()},
		),
	)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(first.Bytes), "a document JSON cannot hold is left out")

	// the delta does not count it as a missing flag
	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 1, statsOf(t, store).DeltaPasses)

	// the writer repairs it
	env.srv.Upsert(database, collection, stamped(2, "bad", serverNow-100))

	fixed, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"bad":{}}`, string(fixed.Bytes))
	assert.Equal(t, 2, statsOf(t, store).DeltaPasses)
}

func TestMongoStore_Get_DeltaLimit(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: limit})
	require.NoError(t, err)

	env.srv.Upsert(database, collection, stamped(2, "b", serverNow-500))

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 5})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
}

func nan() float64 { return math.NaN() }

func TestMongoStore_Get_StatementFails(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))
	env.srv.InjectOn("aggregate", mongofake.FaultError)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err, "a statement that fails for no reason of the index does not fail the plain read")
	assert.JSONEq(
		t,
		`{"a":{"updatedAt":"2027-01-15T07:59:59Z"}}`,
		string(first.Bytes),
		"read as a collection without the index",
	)

	env.srv.InjectOn("aggregate", mongofake.FaultNone)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the next pass does not ask again before the backstop interval")

	env.advance(11 * time.Minute)

	second, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(second.Bytes), "the question is asked again once in a backstop interval")
	assert.True(t, statsOf(t, store).StoreNowSupplied)
}
