package mongostore_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// idle reads the file n times with the ETag it has: every pass answers not modified.
func idle(t *testing.T, store *mongostore.Store, etag string, n int) {
	t.Helper()

	for i := range n {
		_, err := read(t.Context(), store, keyFlags, etag)
		require.ErrorIs(t, err, objectstore.ErrNotModified, "pass %d", i)
	}
}

// TestMongoStore_Get_StatementFailing: a statement that fails with an error that says nothing about the index, on a
// file known to be opted in. One failed statement followed by an answer is no change of state (no line, no cause). From
// the second failure in a row: one WARN with the class of the error and the cause statementFailing. From the third
// the statement is asked once in a backstop interval (30 passes: 3 statements). One INFO and no cause when it answers.
func TestMongoStore_Get_StatementFailing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantClass string
		fault     mongofake.Fault
	}{
		{name: "a server error", fault: mongofake.FaultError, wantClass: "MongoDB is not available"},
		{name: "a permission revoked", fault: mongofake.FaultUnauthorized, wantClass: "MongoDB access refused"},
	}

	for _, tt := range tests {
		t.Run(tt.name+" persists", func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			store, out := env.loggedStore(t)
			env.srv.SetClock(serverNow)
			env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

			first, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)
			idle(t, store, first.ETag, 2)

			before := aggregates(env)

			env.srv.InjectOn("aggregate", tt.fault)
			env.srv.Upsert(database, collection, stamped(2, "b", serverNow-500))

			second, err := read(t.Context(), store, keyFlags, first.ETag)
			require.NoError(t, err)
			assert.JSONEq(t, `{"a":{},"b":{}}`, string(second.Bytes), "the plain find serves the pass")
			assert.Empty(t, causeOf(t, store), "one failure is no state")

			idle(t, store, second.ETag, 29)

			assert.Equal(t, before+3, aggregates(env), "3 statements in 30 passes")
			assert.Equal(t, 1, strings.Count(out.String(), msgFailing))
			assert.Contains(t, out.String(), tt.wantClass)
			assert.Equal(t, deltaset.CauseStatementFailing, causeOf(t, store))

			env.advance(11 * time.Minute)
			idle(t, store, second.ETag, 5)

			assert.Equal(t, before+4, aggregates(env), "one more statement in the next interval")
			assert.Equal(t, 1, strings.Count(out.String(), msgFailing), "logged on the change of state only")

			env.srv.InjectOn("aggregate", mongofake.FaultNone)
			env.advance(11 * time.Minute)
			idle(t, store, second.ETag, 1)

			assert.Equal(t, 1, strings.Count(out.String(), msgAnswers))
			assert.Empty(t, causeOf(t, store))

			env.srv.Upsert(database, collection, stamped(3, "c", serverNow+500))

			deltas := statsOf(t, store).DeltaPasses

			third, err := read(t.Context(), store, keyFlags, second.ETag)
			require.NoError(t, err)
			assert.JSONEq(t, `{"a":{},"b":{},"c":{}}`, string(third.Bytes))
			assert.Greater(t, statsOf(t, store).DeltaPasses, deltas, "deltas again")
		})
	}

	t.Run("a single failure is no state", func(t *testing.T) {
		t.Parallel()

		env := newDeltaEnv(t)
		store, out := env.loggedStore(t)
		env.srv.SetClock(serverNow)
		env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

		first, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)

		env.srv.InjectOn("aggregate", mongofake.FaultError)

		_, err = read(t.Context(), store, keyFlags, first.ETag)
		require.ErrorIs(t, err, objectstore.ErrNotModified)

		env.srv.InjectOn("aggregate", mongofake.FaultNone)
		idle(t, store, first.ETag, 29)

		assert.NotContains(t, out.String(), msgFailing)
		assert.NotContains(t, out.String(), msgAnswers)
		assert.Empty(t, causeOf(t, store))
		assert.Positive(t, statsOf(t, store).DeltaPasses, "deltas again at the next pass")
	})
}

// TestMongoStore_Get_FirstUseFailure: the first statement of a file fails with an error that says nothing about the
// index. The mode stays unknown: the pass is served by the plain read as for a file that did not opt in, and the next
// pass asks again, up to 3 statements in a row; then once in a backstop interval.
func TestMongoStore_Get_FirstUseFailure(t *testing.T) {
	t.Parallel()

	t.Run("a transient failure", func(t *testing.T) {
		t.Parallel()

		env := newDeltaEnv(t)
		store := env.storeOn(t)
		env.srv.SetClock(serverNow)
		env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))
		env.srv.InjectOn("aggregate", mongofake.FaultError)

		first, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.JSONEq(
			t, `{"a":{"updatedAt":"2027-01-15T07:59:59Z"}}`, string(first.Bytes), "as for a file not opted in",
		)
		assert.Empty(t, store.Stats(), "not listed before the mode is known")

		env.srv.InjectOn("aggregate", mongofake.FaultNone)

		second, err := read(t.Context(), store, keyFlags, first.ETag)
		require.NoError(t, err, "asked again at the next pass")
		assert.JSONEq(t, `{"a":{}}`, string(second.Bytes))
		assert.NotEqual(t, first.ETag, second.ETag)
		assert.Equal(t, 2, aggregates(env))

		idle(t, store, second.ETag, 28)

		assert.Equal(t, 30, aggregates(env), "a delta at every pass: the mode is known")
	})

	t.Run("a persistent failure", func(t *testing.T) {
		t.Parallel()

		env := newDeltaEnv(t)
		store, out := env.loggedStore(t)
		env.srv.SetClock(serverNow)
		env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))
		env.srv.InjectOn("aggregate", mongofake.FaultError)

		first, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)

		idle(t, store, first.ETag, 29)

		assert.Equal(t, 3, aggregates(env), "3 statements in a row, then none until the interval")

		env.advance(11 * time.Minute)
		idle(t, store, first.ETag, 5)

		assert.Equal(t, 4, aggregates(env), "one statement in the next interval")
		assert.Empty(t, out.String(), "nothing is logged for a file of unknown mode: it is read as before the feature")
		assert.Empty(t, store.Stats())

		env.srv.InjectOn("aggregate", mongofake.FaultNone)
		env.advance(11 * time.Minute)

		second, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":{}}`, string(second.Bytes))
		assert.Len(t, store.Stats(), 1)
	})
}

// TestMongoStore_Get_RefusedThenIndexDropped: the index is dropped while the file is in the state statementRefused. The
// end of the refusal is no "accepts the statement again": the one WARN of the dropped index says what happened.
func TestMongoStore_Get_RefusedThenIndexDropped(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	env.srv.InjectOn("aggregate", mongofake.FaultBadValue)
	env.srv.Upsert(database, collection, stamped(2, "b", serverNow-500))

	second, err := read(t.Context(), store, keyFlags, first.ETag)
	require.NoError(t, err)
	require.Equal(t, deltaset.CauseStatementRefused, causeOf(t, store))

	env.srv.InjectOn("aggregate", mongofake.FaultNone)
	env.srv.DropIndex(database, collection, indexName)

	_, err = read(t.Context(), store, keyFlags, second.ETag)
	require.NoError(t, err, "the date is part of the definition again")

	assert.Equal(t, 1, strings.Count(out.String(), msgGone))
	assert.NotContains(t, out.String(), msgAccepts)
	assert.Equal(t, deltaset.CauseIndexDropped, causeOf(t, store))
}
