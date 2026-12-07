package mongostore_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

func aggregates(env *deltaEnv) int {
	count := 0

	for _, command := range env.srv.Commands() {
		if command == aggregate {
			count++
		}
	}

	return count
}

// TestMongoStore_Get_ProbeCadence: a file not known to be opted in asks the server once in a backstop interval,
// whatever the class of the answer that says something about the index; at once at the first use. 30 passes at one instant send one statement, and one more
// pass an interval later sends the next.
func TestMongoStore_Get_ProbeCadence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup func(env *deltaEnv)
		name  string
	}{
		{name: "no index", setup: func(env *deltaEnv) { env.srv.DropIndex(database, collection, indexName) }},
		{name: "no right to aggregate", setup: func(env *deltaEnv) {
			env.srv.InjectOn("aggregate", mongofake.FaultUnauthorized)
		}},
		{name: "a statement the server refuses", setup: func(env *deltaEnv) {
			env.srv.InjectOn("aggregate", mongofake.FaultBadValue)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			store := env.storeOn(t)
			env.srv.SetClock(serverNow)
			env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))
			tt.setup(env)

			first, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			for range 29 {
				_, err = read(t.Context(), store, keyFlags, first.ETag)
				require.ErrorIs(t, err, objectstore.ErrNotModified)
			}

			assert.Equal(t, 1, aggregates(env), "one statement in 30 passes")

			env.advance(11 * time.Minute)

			_, err = read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, 2, aggregates(env), "asked again after the backstop interval")
		})
	}
}

// TestMongoStore_Get_StatementRefused: a refusal of the statement that is no missing index is one ERROR, shown as the
// cause of the file, with full reads meanwhile; it ends with one INFO when the server accepts the statement.
func TestMongoStore_Get_StatementRefused(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := env.loggedStore(t)
	env.srv.SetClock(serverNow)
	env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))
	env.srv.InjectOn("aggregate", mongofake.FaultBadValue)

	first, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"updatedAt":"2027-01-15T07:59:59Z"}}`, string(first.Bytes))
	assert.Equal(t, deltaset.CauseStatementRefused, causeOf(t, store))
	assert.Equal(t, 1, strings.Count(out.String(), "refuses the statement"))

	env.advance(11 * time.Minute)

	_, err = read(t.Context(), store, keyFlags, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Equal(t, 1, strings.Count(out.String(), "refuses the statement"), "once, on the change of state")

	env.srv.InjectOn("aggregate", mongofake.FaultNone)
	env.advance(11 * time.Minute)

	second, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{}}`, string(second.Bytes))
	assert.Empty(t, causeOf(t, store))
	assert.Equal(t, 1, strings.Count(out.String(), "accepts the statement"))
}

// TestMongoStore_Get_OptedInStatementFails: a file that is known to be opted in keeps its mode when a statement fails
// (a failing statement, or a refusal): the plain find serves that pass and the next pass asks again; a failing
// statement is asked 3 times in a row, then once in a backstop interval, a refused one at every pass.
func TestMongoStore_Get_OptedInStatementFails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		fault          mongofake.Fault
		wantAggregates int
	}{
		{name: "a failing statement backs off", fault: mongofake.FaultError, wantAggregates: 3},
		{name: "a refused statement is asked at every pass", fault: mongofake.FaultBadValue, wantAggregates: 29},
	}

	for _, tt := range tests {
		fault, wantAggregates := tt.fault, tt.wantAggregates

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			store := env.storeOn(t)
			env.srv.SetClock(serverNow)
			env.srv.Set(database, collection, stamped(1, "a", serverNow-1000))

			first, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			_, err = read(t.Context(), store, keyFlags, first.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			before := aggregates(env)

			env.srv.InjectOn("aggregate", fault)
			env.srv.Upsert(database, collection, stamped(2, "b", serverNow-500))

			second, err := read(t.Context(), store, keyFlags, first.ETag)
			require.NoError(t, err)
			assert.JSONEq(
				t,
				`{"a":{},"b":{}}`,
				string(second.Bytes),
				"the plain find serves the pass, without updatedAt",
			)

			for range 28 {
				_, err = read(t.Context(), store, keyFlags, second.ETag)
				require.ErrorIs(t, err, objectstore.ErrNotModified)
			}

			assert.Equal(t, before+wantAggregates, aggregates(env))
			require.Len(t, store.Stats(), 1, "the file keeps its mode")

			env.srv.InjectOn("aggregate", mongofake.FaultNone)
			env.advance(11 * time.Minute)

			_, err = read(t.Context(), store, keyFlags, second.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified)
			assert.Empty(t, causeOf(t, store))
		})
	}
}
