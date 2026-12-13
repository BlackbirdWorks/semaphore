package mongostore_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// TestMongoStore_Get_Snapshot: the delta statement asks for the read concern snapshot; a server that is no replica
// set member refuses it, the store asks again without it and does not ask for it again.
func TestMongoStore_Get_Snapshot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		replicaSet    bool
		wantSnapshots int
	}{
		{name: "a replica set reads one point in time", replicaSet: true, wantSnapshots: 3},
		{name: "a standalone server is asked once, then read with the default"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.srv.AllowSnapshot(tt.replicaSet)

			store := env.storeOn(t)
			env.srv.SetClock(serverNow)
			env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

			first, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			for range 2 {
				_, err = read(t.Context(), store, keyFlags, first.ETag)
				require.ErrorIs(t, err, objectstore.ErrNotModified)
			}

			assert.Equal(t, tt.wantSnapshots, env.srv.Snapshots())
			assert.Equal(t, 2, statsOf(t, store).DeltaPasses)

			commands := env.srv.Commands()
			if !tt.replicaSet {
				require.Len(t, commands, 5, "the refused attempt is paid once")
			}
		})
	}
}

// TestMongoStore_Get_ReplaceWithoutStamp: a replace that drops the update time is seen in the same pass, not at the
// backstop.
func TestMongoStore_Get_ReplaceWithoutStamp(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000), stamped(2, "b", serverNow-2000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	env.srv.Upsert(database, collection, flagDoc(1, "a", bson.E{Key: fieldNote, Value: "REPLACED"}))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"REPLACED"},"b":{}}`, string(second.Bytes))
	assert.Equal(t, 1, strings.Count(out.String(), msgBare))
	assert.True(t, statsOf(t, store).DeltaUnavailable)
	assert.Equal(t, deltaset.CauseDocumentsWithoutUpdateTime, causeOf(t, store))

	env.srv.Upsert(database, collection, stamped(1, "a", serverNow-10))

	third, err := read(t.Context(), store, keyFlags, second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{},"b":{}}`, string(third.Bytes))
	assert.Empty(t, causeOf(t, store), "the cause is gone once every document has an update time")
}

// TestMongoStore_Get_DuplicateNames: two documents of one name are read in full at every pass, so a delete or an update
// of either is seen at once and no rule between the two can flip.
func TestMongoStore_Get_DuplicateNames(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(
		database,
		collection,
		flagDoc(
			1,
			"a",
			bson.E{Key: fieldNote, Value: "one"},
			bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 5000)},
		),
		flagDoc(
			2,
			"a",
			bson.E{Key: fieldNote, Value: "two"},
			bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 4000)},
		),
	)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"two"}}`, string(first.Bytes), "the greater _id")
	assert.Equal(t, deltaset.CauseDuplicateNames, causeOf(t, store))
	assert.Equal(t, 1, strings.Count(out.String(), "a flag name is used by several documents; every pass"))

	env.srv.Remove(database, collection, 2)

	// the only document left is older than the one held: held back for the grace, then taken
	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	env.advance(deltaset.DefaultStaleGrace)

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"one"}}`, string(second.Bytes), "the deleted document is not served")
	assert.Contains(t, out.String(), "each name is used once", "and the state is left once")
	assert.Zero(t, statsOf(t, store).DeltaPasses)
	assert.Empty(t, causeOf(t, store), "the cause is gone with the duplicate")

	env.srv.Upsert(
		database,
		collection,
		flagDoc(
			1,
			"a",
			bson.E{Key: fieldNote, Value: "one2"},
			bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 100)},
		),
	)

	third, err := read(t.Context(), store, keyFlags, second.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"one2"}}`, string(third.Bytes))
	assert.Equal(t, 1, statsOf(t, store).DeltaPasses)
}

// TestMongoStore_Get_StampMovedBack: a write that changes a document and sets an old update time is as invisible to a
// delta as one that keeps it: the backstop full read finds it and warns once.
func TestMongoStore_Get_StampMovedBack(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000), stamped(2, "b", serverNow-500))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	old := serverNow - int64(time.Hour/time.Millisecond)
	env.srv.Upsert(database, collection,
		flagDoc(1, "a", bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(old)}, bson.E{Key: fieldNote, Value: 1}))

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "a delta cannot see it")

	env.advance(11 * time.Minute)

	// the full read finds a document older than the held one: it is held back for the grace, then taken
	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	env.advance(deltaset.DefaultStaleGrace)

	got, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":1},"b":{}}`, string(got.Bytes))
	assert.Equal(t, 1, strings.Count(out.String(), msgStale))
	assert.Equal(t, deltaset.CauseStaleUpdateTimes, causeOf(t, store))
}

// TestMongoStore_Get_TooLarge: every refusal of the server for the size of the statement is a full read, never a failed
// pass. The mapped codes differ from any other failure in what the operator sees and in the cost: no WARN and no
// cause (a size limit is no failing statement), the mode kept, and the statement is followed by the probe in the same
// pass (two aggregates for each pass).
func TestMongoStore_Get_TooLarge(t *testing.T) {
	t.Parallel()

	tests := []struct {
		limit func(env *deltaEnv)
		name  string
	}{
		{name: "a document over 16 MiB (10334)", limit: func(env *deltaEnv) { env.srv.SetMaxDocument(10) }},
		{name: "a group over its memory (292)", limit: func(env *deltaEnv) { env.srv.SetGroupMemory(1) }},
		{name: "an accumulator over its memory (146)", limit: func(env *deltaEnv) {
			env.srv.SetGroupMemoryCode(146)
			env.srv.SetGroupMemory(1)
		}},
		{name: "a facet over its limit (4031700)", limit: func(env *deltaEnv) {
			env.srv.SetGroupMemoryCode(4031700)
			env.srv.SetGroupMemory(1)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			store, out := env.loggedStore(t)
			env.srv.SetClock(serverNow)
			env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

			first, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			tt.limit(env)
			env.srv.Upsert(database, collection, stamped(2, "b", serverNow-500))

			before := aggregates(env)

			got, err := read(t.Context(), store, keyFlags, first.ETag)
			require.NoError(t, err)
			assert.JSONEq(t, `{"a":{},"b":{}}`, string(got.Bytes))
			assert.Equal(t, 2, statsOf(t, store).FullPasses)

			for range 4 {
				_, err = read(t.Context(), store, keyFlags, got.ETag)
				require.ErrorIs(t, err, objectstore.ErrNotModified)
			}

			assert.Equal(t, before+10, aggregates(env), "the statement and the probe at every pass: 5 passes")
			assert.NotContains(t, out.String(), msgFailing, "a size limit is no failing statement")
			assert.Empty(t, causeOf(t, store))
		})
	}
}

// TestMongoStore_Get_IndexDropped: an opted in collection whose index is dropped is read as before, with one WARN, and
// stays listed with the cause indexDropped, and is read by deltas again when the index is back.
func TestMongoStore_Get_IndexDropped(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	env.srv.DropIndex(database, collection, indexName)

	for range 3 {
		got, readErr := read(t.Context(), store, keyFlags, first.ETag)
		require.NoError(t, readErr)
		assert.Contains(t, string(got.Bytes), fieldUpdatedAt, "the date is part of the definition again")
	}

	assert.Equal(t, 1, strings.Count(out.String(), msgGone))
	assert.Equal(t, deltaset.CauseIndexDropped, causeOf(t, store), "the operator sees why in /info")

	env.srv.AddIndex(database, collection, indexName, bson.D{{Key: fieldUpdatedAt, Value: 1}})
	env.advance(11 * time.Minute)

	back, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(back.Bytes), "the date is no part of the definition again")
	assert.Empty(t, causeOf(t, store), "the cause is gone when the index is back")
}

// TestMongoStore_Retain_InFlight: a pass that finishes after Retain dropped its file leaves nothing behind that a file
// of the same name, added again, could be given.
func TestMongoStore_Retain_InFlight(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

	var (
		once    sync.Once
		reached = make(chan struct{})
		release = make(chan struct{})
	)

	env.srv.Hold(func(ctx context.Context) error {
		commands := env.srv.Commands()
		if commands[len(commands)-1] != findCommand {
			return nil
		}

		once.Do(func() {
			close(reached)

			select {
			case <-release:
			case <-ctx.Done():
			}
		})

		return nil
	})

	done := make(chan error, 1)

	go func() {
		_, err := read(t.Context(), store, keyFlags, "")
		done <- err
	}()

	select {
	case <-reached:
	case <-time.After(waitBound):
		require.FailNow(t, "the read did not reach the server")
	}

	store.Retain(nil)
	close(release)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(waitBound):
		require.FailNow(t, "the read did not end")
	}

	env.srv.Set(database, collection)

	got, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(got.Bytes), "the file of the dropped pass is not served for the empty collection")
}

// TestMongoStore_Get_ClockLost: a statement that fails while the file is read in full leaves the pass without the clock
// of the server. The pass still serves what the find read, in the shape of an opted in file (the update time is no part
// of the flag), and /info says the clock was not supplied until a statement answers again.
func TestMongoStore_Get_ClockLost(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store := env.storeOn(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000), flagDoc(2, "b")) // "b" has no update time

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.True(t, statsOf(t, store).StoreNowSupplied)

	env.srv.InjectOn("aggregate", mongofake.FaultError)
	env.srv.Upsert(database, collection, flagDoc(1, "a",
		bson.E{Key: fieldNote, Value: 1}, bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 500)}))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":1},"b":{}}`, string(second.Bytes), "the shape of an opted in file is kept")

	assert.False(t, statsOf(t, store).StoreNowSupplied, "the pass had no clock of the server, and /info says so")

	env.srv.InjectOn("aggregate", mongofake.FaultNone)

	_, err = read(t.Context(), store, keyFlags, second.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.True(t, statsOf(t, store).StoreNowSupplied, "a statement that answers again brings the clock back")
}

// TestMongoStore_Get_DuplicateAppears: a second document of a name that appears while the file is read by deltas is
// seen by the count of the statement (documents above names): the pass reads in full, and the greater _id wins as it
// does in a full read, though the delta alone would take the document with the later update time.
func TestMongoStore_Get_DuplicateAppears(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, flagDoc(5, "a",
		bson.E{Key: fieldNote, Value: "five"}, bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 5000)}))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"note":"five"}}`, string(first.Bytes))

	env.srv.Upsert(database, collection, flagDoc(2, "a",
		bson.E{Key: fieldNote, Value: "two"}, bson.E{Key: fieldUpdatedAt, Value: bson.DateTime(serverNow - 100)}))

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the greater _id wins: the file does not change")

	assert.Equal(t, 1, strings.Count(out.String(), "a flag name is used by several documents; every pass"))
	assert.Equal(t, deltaset.CauseDuplicateNames, causeOf(t, store))
}
