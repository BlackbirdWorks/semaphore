package dynamostore_test

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

const codeValidation = "ValidationException"

// loggedStore is a store on the env whose log lines go to the buffer.
func loggedStore(t *testing.T, env *deltaEnv, opts ...dynamostore.Option) (*dynamostore.Store, *lockedBuffer) {
	t.Helper()

	out := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))

	all := append([]dynamostore.Option{dynamostore.WithTiming(deltaset.Config{Elapsed: env.now})}, opts...)

	store, err := dynamostore.New(direct{client: env.client}, connName, logger, all...)
	require.NoError(t, err)

	return store, out
}

func statsOf(t *testing.T, store *dynamostore.Store, file string) deltaset.Stats {
	t.Helper()

	for _, one := range store.Stats() {
		if one.Key == file {
			return one.Stats
		}
	}

	require.Failf(t, "no stats", "file %s", file)

	return deltaset.Stats{}
}

// An index that is missing or refused does not freeze the flags: the pass reads the file in full, says so once, and
// says so once when deltas work again.
func TestStore_Get_IndexUnusable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		setup func(env *deltaEnv)
		fix   func(env *deltaEnv)
	}{
		{
			name: "the request is refused",
			setup: func(env *deltaEnv) {
				env.spy.arm(&fault{kind: callIndex, status: http.StatusBadRequest, code: codeValidation})
			},
			fix: func(env *deltaEnv) { env.spy.arm(nil) },
		},
		{
			name: "the permission is refused",
			setup: func(env *deltaEnv) {
				env.spy.arm(&fault{kind: callIndex, status: http.StatusBadRequest, code: codeDenied})
			},
			fix: func(env *deltaEnv) { env.spy.arm(nil) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))

			store, out := loggedStore(t, env)
			first := getFile(t, store, "")
			require.NoError(t, first.err)

			tt.setup(env)
			env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 0))

			second := getFile(t, store, first.etag)
			require.NoError(t, second.err, "the pass reads the file in full instead")
			assert.Equal(t, "a2", second.flags["a"])

			env.put(t, flagItem(deltaFileKey, "a", "a3", at(updLater+1), 0))

			third := getFile(t, store, second.etag)
			require.NoError(t, third.err)
			assert.Equal(t, "a3", third.flags["a"], "every pass is current")

			stats := statsOf(t, store, deltaFileKey)
			assert.True(t, stats.DeltaUnavailable)
			assert.Equal(t, deltaset.ReasonDeltaUnavailable, stats.LastFullReason)
			assert.Equal(t, 1, strings.Count(out.String(), "cannot be used"), "one line for the state, not one per pass")
			assert.Contains(t, out.String(), `"level":"ERROR"`)
			assert.Contains(t, out.String(), dynamokey.IndexChanged)

			tt.fix(env)
			env.put(t, flagItem(deltaFileKey, "a", "a4", at(updLater+2), 0))

			fourth := getFile(t, store, third.etag)
			require.NoError(t, fourth.err)
			assert.Equal(t, "a4", fourth.flags["a"])
			assert.False(t, statsOf(t, store, deltaFileKey).DeltaUnavailable)
			assert.Equal(t, 1, strings.Count(out.String(), "works again"))
		})
	}
}

// A table without the index, as the fake answers it, takes the same road.
func TestStore_Get_IndexMissing(t *testing.T) {
	t.Parallel()

	env := newBareEnv(t, 1)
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
	assert.True(t, statsOf(t, store, deltaFileKey).DeltaUnavailable)
}

// An item whose definition cannot be read does not remove the flag: the definition held stays served, the state is
// logged once (no key, no content), and once more when the item is repaired.
func TestStore_Get_Unreadable(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", secret, at(updBase), 0))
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
	assert.NotContains(t, out.String(), secret)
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
	assert.Zero(t, statsOf(t, store, deltaFileKey).FullPasses, "nothing was committed")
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
	assert.Equal(t, 1, statsOf(t, store, deltaFileKey).FutureItems, "but it is in the future of the earliest Date")
}

// The timeout of a call is the one of that call: each has the whole of it, not what is left of the read.
func TestStore_Get_RequestTimeoutIsPerCall(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		opts    []dynamostore.Option
		wantMin time.Duration
		wantMax time.Duration
	}{
		{name: "the default is 30 seconds", wantMin: 25 * time.Second, wantMax: 30 * time.Second},
		{
			name: "the setting", opts: []dynamostore.Option{dynamostore.WithRequestTimeout(time.Hour)},
			wantMin: 59 * time.Minute, wantMax: time.Hour,
		},
		{
			name: "a negative value keeps the default", opts: []dynamostore.Option{dynamostore.WithRequestTimeout(-time.Hour)},
			wantMin: 25 * time.Second, wantMax: 30 * time.Second,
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

			left := env.spy.timeLeft()
			require.Len(t, left, 4)

			for _, each := range left {
				assert.Greater(t, each, tt.wantMin)
				assert.LessOrEqual(t, each, tt.wantMax)
			}
		})
	}
}

// A call that takes longer than the request timeout fails the read with the deadline, after calls that were fast.
func TestStore_Get_CallOverTheTimeout(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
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
}

// A table that never ends (pages with a cursor and no item) is ended by the deadline of the whole read, which the store
// sets itself: the caller's context has no deadline. The test cuts the read after many pages, so a store without the
// deadline fails instead of running for ever.
func TestStore_Get_EndlessPages(t *testing.T) {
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
	assert.Greater(t, env.spy.cursorsAdded(), 1, "the pages went on until the deadline")
}
