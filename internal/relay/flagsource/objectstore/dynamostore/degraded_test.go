package dynamostore_test

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

const (
	codeValidation = "ValidationException"
	codeNotFound   = "ResourceNotFoundException"
)

// loggedStore is a store on the env whose log lines go to the buffer.
func loggedStore(t *testing.T, env *deltaEnv) (*dynamostore.Store, *lockedBuffer) {
	t.Helper()

	out := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))

	store, err := dynamostore.New(direct{client: env.client}, connName, logger,
		dynamostore.WithTiming(deltaset.Config{Elapsed: env.now}))
	require.NoError(t, err)

	return store, out
}

func statsOf(t *testing.T, store *dynamostore.Store) deltaset.Stats {
	t.Helper()

	all := store.Stats()
	for i := range all {
		if all[i].Key == deltaFileKey {
			return all[i].Stats
		}
	}

	require.Fail(t, "no stats for the file")

	return deltaset.Stats{}
}

// An index that is missing or refused does not freeze the flags: the pass reads the file in full, says so once, and
// says so once when deltas work again.
func TestStore_Get_IndexUnusable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		code string
	}{
		{name: "the request is refused", code: codeValidation},
		{name: "the permission is refused", code: codeDenied},
		{name: "the service answers resource not found for the index", code: codeNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))

			store, out := loggedStore(t, env)
			first := getFile(t, store, "")
			require.NoError(t, first.err)

			env.spy.arm(&fault{kind: callIndex, status: http.StatusBadRequest, code: tt.code})
			env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 0))

			second := getFile(t, store, first.etag)
			require.NoError(t, second.err, "the pass reads the file in full instead")
			assert.Equal(t, "a2", second.flags["a"])

			env.put(t, flagItem(deltaFileKey, "a", "a3", at(updLater+1), 0))

			third := getFile(t, store, second.etag)
			require.NoError(t, third.err)
			assert.Equal(t, "a3", third.flags["a"], "every pass is current")

			stats := statsOf(t, store)
			assert.True(t, stats.DeltaUnavailable)
			assert.Equal(t, deltaset.ReasonDeltaUnavailable, stats.LastFullReason)
			assert.Equal(t, 1, strings.Count(out.String(), "cannot be used"), "one line for the state")
			assert.Contains(t, out.String(), `"level":"ERROR"`)
			assert.Contains(t, out.String(), dynamokey.IndexChanged)

			env.spy.arm(nil)
			env.put(t, flagItem(deltaFileKey, "a", "a4", at(updLater+2), 0))

			fourth := getFile(t, store, third.etag)
			require.NoError(t, fourth.err)
			assert.Equal(t, "a4", fourth.flags["a"])
			assert.False(t, statsOf(t, store).DeltaUnavailable)
			assert.Equal(t, 1, strings.Count(out.String(), "works again"))
		})
	}
}

// A table without the index, as the fake answers it, takes the same road.
func TestStore_Get_IndexMissing(t *testing.T) {
	t.Parallel()

	env := newBareEnv(t)
	env.srv.CreateTable(deltaTable, &dynamofake.Schema{
		HashKey: dynamokey.AttrPK, HashType: dynamofake.TypeS, RangeKey: dynamokey.AttrSK, RangeType: dynamofake.TypeS,
	})
	env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))

	store := env.storeOn(t)
	first := getFile(t, store, "")
	require.NoError(t, first.err)

	env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 0))

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.Equal(t, "a2", second.flags["a"])
	assert.True(t, statsOf(t, store).DeltaUnavailable)
}

// An item whose definition cannot be read does not remove the flag: the definition held stays served, the state is
// logged once (no key, no content), and once more when the item is repaired.
func TestStore_Get_Unreadable(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", plantedSecret(), at(updBase), 0))
	env.put(t, flagItem(deltaFileKey, "b", "b-def", at(updBase), 0))

	store, out := loggedStore(t, env)
	first := getFile(t, store, "")
	require.NoError(t, first.err)

	env.put(t, `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#a"},"upd":{"N":"`+at(updLater)+`"},`+
		`"def":{"M":{"blob":{"B":"AAEC"}}}}`)

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.True(t, second.notModified, "the held definition is still the file")
	assert.Equal(t, 1, strings.Count(out.String(), "cannot hold are not read"), "logged at once, in the delta")

	third := getFile(t, store, second.etag)
	assert.True(t, third.notModified)

	env.advance(deltaset.DefaultReconcileEvery)

	fourth := getFile(t, store, third.etag)
	assert.True(t, fourth.notModified, "a full read keeps the held definition")
	assert.Equal(t, 1, strings.Count(out.String(), "cannot hold are not read"), "one line for the state")

	env.put(t, flagItem(deltaFileKey, "a", "a-fixed", at(updLater+60_000), 0))

	fifth := getFile(t, store, fourth.etag)
	require.NoError(t, fifth.err)
	assert.Equal(t, "a-fixed", fifth.flags["a"])
	assert.Equal(t, 1, strings.Count(out.String(), "can be read again"))
	assert.NotContains(t, out.String(), plantedSecret())
}

// A full read that finds no item at all is an empty file, and says so once; it says so again when items appear.
func TestStore_Get_EmptyPartition(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	store, out := loggedStore(t, env)

	first := getFile(t, store, "")
	require.NoError(t, first.err)
	assert.Empty(t, first.flags)

	env.advance(deltaset.DefaultReconcileEvery)

	second := getFile(t, store, first.etag)
	assert.True(t, second.notModified)
	assert.Equal(t, 1, strings.Count(out.String(), "holds no items"))
	assert.Contains(t, out.String(), `"level":"WARN"`)
	assert.Contains(t, out.String(), `"table":"semaphore_flags"`)

	env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))
	env.advance(deltaset.DefaultReconcileEvery)

	third := getFile(t, store, second.etag)
	require.NoError(t, third.err)
	assert.Equal(t, "a-def", third.flags["a"])
	assert.Equal(t, 1, strings.Count(out.String(), "holds items"))
}

// Flags that were served and vanish from the table with no tombstone leave the file at the full read, with the warning.
func TestStore_Get_EmptiedPartition(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))

	store, out := loggedStore(t, env)
	first := getFile(t, store, "")
	require.NoError(t, first.err)

	require.NoError(t, env.srv.Delete(deltaTable, `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#a"}}`))
	env.advance(deltaset.DefaultReconcileEvery)

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.Empty(t, second.flags, "a hard delete is applied")
	assert.Equal(t, 1, strings.Count(out.String(), "holds no items"))
}

// An idle poll is one index Query and no BatchGetItem: the index lists the update times the store holds already.
func TestStore_Get_IdlePoll(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	etag := first.etag

	const polls = 5

	for range polls {
		got := getFile(t, store, etag)
		require.True(t, got.notModified)
	}

	assert.Empty(t, requestsOf(env, targetBatch), "no batch read for keys whose update time is held")
	assert.Len(t, requestsOf(env, targetQuery), 1+polls, "the first read and one index Query per poll")
}

// The index lists a key on two pages: the key is read once (the service refuses a batch with a key twice).
func TestStore_Get_KeyListedTwice(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 0))
	env.spy.setDuplicate()

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.Equal(t, "a2", second.flags["a"])
	assert.Equal(t, 1, env.spy.cursorsAdded(), "the spy listed the items again on a second page")

	for _, batch := range requestsOf(env, targetBatch) {
		assert.Equal(t, 1, batch.Keys)
	}
}

// A call whose context ended is a failed pass, also when the SDK got a success with no item: the answer must not be
// taken for an empty file.
func TestStore_Get_EndedCallIsNotAnEmptyFile(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))

	store := env.storeOn(t)
	ctx, cancel := context.WithCancel(t.Context())

	env.spy.setCanceller(cancel)

	_, err := store.Get(ctx, objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})
	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, statsOf(t, store).FullPasses, "nothing was committed")
}

// The store clock of a pass is the earliest Date header of it: an update time is in the future when it is past the
// earliest answer plus the overlap, though a later answer would make it current.
func TestStore_Get_StoreClockIsTheEarliestDate(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	fakeNow := time.UnixMilli(updBase).Add(10 * time.Minute)

	env.put(t, flagItem(deltaFileKey, "n", "n-def", at(updBase+15*60_000), 0))
	// the index answer is dated now, the batch answer 20 minutes later: the item is 5 minutes ahead of the first
	env.spy.setDates(fakeNow, fakeNow.Add(20*time.Minute))

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.Equal(t, "n-def", second.flags["n"], "applied")
	assert.Equal(t, 1, statsOf(t, store).FutureItems, "but it is in the future of the earliest Date")
}

// The timeout of a call is the one of that call: every call has a deadline of its own, not the one of the read.
func TestStore_Get_RequestTimeoutIsPerCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts []dynamostore.Option
	}{
		{name: "the default"},
		{name: "the setting", opts: []dynamostore.Option{dynamostore.WithRequestTimeout(time.Hour)}},
		{
			name: "a negative value keeps the default",
			opts: []dynamostore.Option{dynamostore.WithRequestTimeout(-time.Hour)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.srv.SetPageItems(1)

			for _, name := range []string{"a", "b", "c", "d"} {
				env.put(t, flagItem(deltaFileKey, name, name, at(updBase), 0))
			}

			require.NoError(t, getFile(t, env.storeOn(t, tt.opts...), "").err)

			seen := map[time.Time]bool{}

			for _, deadline := range env.spy.deadlinesSeen() {
				require.False(t, deadline.IsZero(), "every call has a deadline")

				seen[deadline] = true
			}

			assert.Len(t, seen, 4, "four calls, four deadlines: none is shared")
			assert.Zero(t, env.spy.endedRequests())
		})
	}
}

// A call that takes longer than the request timeout fails the read with the deadline, after calls that were fast. The
// test runs in a `testing/synctest` bubble: the timeout is read from the clock of the bubble, which moves only when
// every goroutine waits, so the fast calls take no time however busy the machine is.
func TestStore_Get_CallOverTheTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env := newBubbleEnv()
		env.srv.SetPageItems(1)

		for _, name := range []string{"a", "b", "c", "d"} {
			env.put(t, flagItem(deltaFileKey, name, name, at(updBase), 0))
		}

		env.srv.StallFrom(3)

		got := getFile(t, env.storeOn(t, dynamostore.WithRequestTimeout(300*time.Millisecond)), "")
		require.ErrorIs(t, got.err, context.DeadlineExceeded)

		var fetch *objectstore.FetchError

		require.ErrorAs(t, got.err, &fetch)
		assert.True(t, fetch.Retryable)
		assert.Len(t, env.srv.Requests(), 3, "the read stops at the call that was held")
		assert.Equal(t, 1, env.spy.endedRequests(), "the held call ended by its own deadline")
	})
}

// A table that never ends (pages with a cursor and no item) is read page after page: an empty page does not end the
// read, and the store gives every page a deadline although the caller's context has none. The test cuts the read by
// the number of pages it has seen, not by time, so the count of pages is the same on every machine.
func TestStore_Get_EndlessPagesKeepGoing(t *testing.T) {
	t.Parallel()

	const stopPages = 200

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))
	env.spy.setEndless(callFull)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() {
		select {
		case <-env.srv.Reached(stopPages):
			cancel()
		case <-ctx.Done():
		}
	}()

	_, err := env.storeOn(t, dynamostore.WithRequestTimeout(time.Hour)).
		Get(ctx, objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})
	require.ErrorIs(t, err, context.Canceled, "only the cut of the test ended the read")

	assert.GreaterOrEqual(t, len(env.srv.Requests()), stopPages, "the pages went on until the cut")

	for _, deadline := range env.spy.deadlinesSeen() {
		require.False(t, deadline.IsZero(), "every page has a deadline, set by the store")
	}
}

// A table that never ends is ended by the deadline of the whole read, which the store sets itself: the caller's context
// has no deadline. The test cuts the read after many pages, so a store without the deadline fails instead of running
// for ever. How many pages the deadline allowed depends on the speed of the machine (the deadline can fall on the
// first page of a loaded one), so the test does not count them: TestStore_Get_EndlessPagesKeepGoing does.
func TestStore_Get_EndlessPagesEndByDeadline(t *testing.T) {
	t.Parallel()

	const stopPages = 100_000

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))
	env.spy.setEndless(callFull)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() {
		select {
		case <-env.srv.Reached(stopPages):
			cancel()
		case <-ctx.Done():
		}
	}()

	_, err := env.storeOn(t, dynamostore.WithRequestTimeout(50*time.Millisecond)).
		Get(ctx, objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})
	require.ErrorIs(t, err, context.DeadlineExceeded, "the deadline of the read ends it, not the cut of the test")

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.True(t, fetch.Retryable)
}
