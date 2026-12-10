package dynamostore_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

// The update times of the tests, in milliseconds: the fake answers with the date 2026-01-01 00:00:00 UTC.
const (
	updBase  = int64(1_767_225_000_000) // ten minutes before the date of the fake
	updLater = updBase + 5*60_000
)

func at(ms int64) string { return strconv.FormatInt(ms, 10) }

// pass is one Get of the file of the tests and what it answered.
type pass struct {
	err         error
	flags       map[string]string
	etag        string
	notModified bool
}

func getFile(t *testing.T, store *dynamostore.Store, etag string) pass {
	t.Helper()

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: deltaKey, ETag: etag, Limit: bodyLimit})

	switch {
	case errors.Is(err, objectstore.ErrNotModified):
		return pass{notModified: true, etag: etag}
	case err != nil:
		return pass{err: err}
	}

	return pass{flags: decode(t, got.Bytes), etag: got.ETag}
}

// seeded is an env with three items at updBase and a store that has read them.
func seeded(t *testing.T) (*deltaEnv, *dynamostore.Store, pass) {
	t.Helper()

	env := newDeltaEnv(t)
	for _, name := range []string{"a", "b", "c"} {
		env.put(t, flagItem(deltaFileKey, name, name+"-def", at(updBase), 0))
	}

	store := env.storeOn(t)
	first := getFile(t, store, "")
	require.NoError(t, first.err)
	require.Len(t, first.flags, 3)

	return env, store, first
}

func requestsOf(env *deltaEnv, target string) []dynamofake.Request {
	var out []dynamofake.Request

	for _, req := range env.srv.Requests() {
		if req.Target == target {
			out = append(out, req)
		}
	}

	return out
}

func TestStore_Get_Reads(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	// the first pass is one consistent Query of the partition
	queries := requestsOf(env, targetQuery)
	require.Len(t, queries, 1)
	assert.True(t, queries[0].ConsistentRead)
	assert.Empty(t, queries[0].Index)

	env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 0))

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.Equal(t, "a2", second.flags["a"])

	// the next pass asks the index (eventually consistent), then the table (consistently), for the changed keys only
	queries = requestsOf(env, targetQuery)
	require.Len(t, queries, 2)
	assert.Equal(t, "changed", queries[1].Index)
	assert.False(t, queries[1].ConsistentRead)

	batches := requestsOf(env, targetBatch)
	require.Len(t, batches, 1)
	assert.True(t, batches[0].ConsistentRead)
	assert.Equal(t, 1, batches[0].Keys, "the index lists every item inside the overlap: only a is not held yet")

	// nothing changed: the index lists the items inside the overlap with the update times the store holds, so an idle
	// poll is one index Query and no read of the table
	third := getFile(t, store, second.etag)
	assert.True(t, third.notModified)
	assert.Len(t, requestsOf(env, targetQuery), 3)
	assert.Len(t, requestsOf(env, targetBatch), 1, "an idle poll reads no item")
}

func TestStore_Get_Paging(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantFull      int
		wantIndex     int
		wantFlagCount int
		items         int
		changed       int
		page          int
	}{
		{name: "pages of two", items: 7, changed: 5, page: 2, wantFull: 3, wantIndex: 3, wantFlagCount: 7},
		{name: "one page", items: 3, changed: 2, page: 100, wantFull: 0, wantIndex: 0, wantFlagCount: 3},
		{
			name:          "a page that ends with the last item",
			items:         4,
			changed:       4,
			page:          4,
			wantFull:      0,
			wantIndex:     0,
			wantFlagCount: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.srv.SetPageItems(tt.page)

			for i := range tt.items {
				env.put(t, flagItem(deltaFileKey, fmt.Sprintf("f%d", i), "v", at(updBase), 0))
			}

			store := env.storeOn(t)
			first := getFile(t, store, "")
			require.NoError(t, first.err)
			assert.Len(t, first.flags, tt.wantFlagCount)
			assert.Equal(t, tt.wantFull, continued(env))

			for i := range tt.changed {
				env.put(t, flagItem(deltaFileKey, fmt.Sprintf("f%d", i), "new", at(updLater), 0))
			}

			second := getFile(t, store, first.etag)
			require.NoError(t, second.err)

			for i := range tt.changed {
				assert.Equal(t, "new", second.flags[fmt.Sprintf("f%d", i)])
			}

			assert.Equal(t, tt.wantFull+tt.wantIndex, continued(env))
		})
	}
}

func continued(env *deltaEnv) int {
	count := 0

	for _, req := range requestsOf(env, targetQuery) {
		if req.Continued {
			count++
		}
	}

	return count
}

func TestStore_Get_BatchChunks(t *testing.T) {
	t.Parallel()

	const items = 250

	env := newDeltaEnv(t)
	for i := range items {
		env.put(t, flagItem(deltaFileKey, fmt.Sprintf("f%03d", i), "v", at(updBase), 0))
	}

	store := env.storeOn(t)
	first := getFile(t, store, "")
	require.NoError(t, first.err)

	for i := range items {
		env.put(t, flagItem(deltaFileKey, fmt.Sprintf("f%03d", i), "new", at(updLater), 0))
	}

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.Equal(t, "new", second.flags["f249"])

	chunks := make([]int, 0, 3)
	for _, req := range requestsOf(env, targetBatch) {
		chunks = append(chunks, req.Keys)
	}

	assert.Equal(t, []int{100, 100, 50}, chunks)
}

func TestStore_Get_Unprocessed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantBatches  int
		leaveCalls   int
		wantRetryErr bool
	}{
		{name: "retried and read", leaveCalls: 2, wantBatches: 3},
		{name: "retried and given up", leaveCalls: 100, wantBatches: 5, wantRetryErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, store, first := seeded(t)
			for _, name := range []string{"a", "b", "c"} {
				env.put(t, flagItem(deltaFileKey, name, name+"-2", at(updLater), 0))
			}

			env.srv.LeaveUnprocessed(1, tt.leaveCalls)

			second := getFile(t, store, first.etag)

			assert.Len(t, requestsOf(env, targetBatch), tt.wantBatches)

			if !tt.wantRetryErr {
				require.NoError(t, second.err)
				assert.Equal(t, "c-2", second.flags["c"])

				return
			}

			var fetch *objectstore.FetchError

			require.ErrorAs(t, second.err, &fetch)
			require.ErrorIs(t, second.err, dynamostore.ErrUnavailable)
			assert.True(t, fetch.Retryable)

			// the state is as it was: the same file is not modified, and the next pass reads the change
			env.srv.LeaveUnprocessed(0, 0)

			third := getFile(t, store, first.etag)
			require.NoError(t, third.err)
			assert.Equal(t, "c-2", third.flags["c"])
		})
	}
}

func TestStore_Get_IndexLag(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	env.srv.SetIndexLag(2)
	env.put(t, flagItem(deltaFileKey, "n", "n-late", at(updLater), 0))

	etag, passes := first.etag, 0

	var got pass

	for passes < 5 {
		passes++

		got = getFile(t, store, etag)
		require.NoError(t, got.err)

		if !got.notModified {
			break
		}
	}

	assert.Greater(t, passes, 1, "the first pass did not see the write: the index trails")
	assert.Equal(t, "n-late", got.flags["n"], "a later pass inside the overlap does")
}

func TestStore_Get_Ties(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	for _, name := range []string{"x", "y", "z"} {
		env.put(t, flagItem(deltaFileKey, name, name+"-def", at(updLater), 0))
	}

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.Equal(t, map[string]string{
		"a": flagADef, "b": "b-def", "c": "c-def", "x": "x-def", "y": "y-def", "z": "z-def",
	}, second.flags, "every item of one update time")

	env.put(t, flagItem(deltaFileKey, "x", "x-rev", at(updLater), 1))

	third := getFile(t, store, second.etag)
	require.NoError(t, third.err)
	assert.True(t, third.notModified, "a delta skips a key whose update time is held")

	env.advance(deltaset.DefaultReconcileEvery)

	fourth := getFile(t, store, third.etag)
	require.NoError(t, fourth.err)
	assert.Equal(t, "x-rev", fourth.flags["x"], "the greater revision of one update time, at the full read")
}

func TestStore_Get_ListedButGone(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	// the index still lists c after the table lost it, and lists the new item d
	env.srv.SetIndexLag(5)
	env.put(t, flagItem(deltaFileKey, "c", "c-2", at(updLater), 0))
	env.srv.ReleaseIndex(deltaTable)
	require.NoError(t, env.srv.Delete(deltaTable, `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#c"}}`))
	env.put(t, flagItem(deltaFileKey, "d", "d-def", at(updLater), 0))
	env.srv.ReleaseIndex(deltaTable)
	env.srv.SetIndexLag(0)

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err, "a key the table lacks does not fail the pass")
	assert.Equal(t, "d-def", second.flags["d"])
	assert.Equal(t, "c-def", second.flags["c"], "a hard delete is settled by the full read, not by the delta")

	env.advance(deltaset.DefaultReconcileEvery)

	third := getFile(t, store, second.etag)
	require.NoError(t, third.err)
	assert.NotContains(t, third.flags, "c")
}

func TestStore_Get_Faults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		kind          string
		code          string
		wantReason    string
		status        int
		wantThrottled bool
		wantRetryable bool
	}{
		{
			name: "full read throttled", kind: callFull, status: http.StatusBadRequest, code: codeThrottle,
			wantReason: objectstore.ReasonError, wantThrottled: true, wantRetryable: true,
		},
		{
			name: "full read server error", kind: callFull, status: http.StatusInternalServerError, code: codeInternal,
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "index query throttled", kind: callIndex, status: http.StatusBadRequest, code: codeThrottle,
			wantReason: objectstore.ReasonError, wantThrottled: true, wantRetryable: true,
		},
		{
			name:          "index query server error",
			kind:          callIndex,
			status:        http.StatusServiceUnavailable,
			code:          "ServiceUnavailable",
			wantReason:    objectstore.ReasonError,
			wantRetryable: true,
		},
		{
			name: "batch throttled", kind: callBatch, status: http.StatusBadRequest, code: codeThrottle,
			wantReason: objectstore.ReasonError, wantThrottled: true, wantRetryable: true,
		},
		{
			name: "batch server error", kind: callBatch, status: http.StatusInternalServerError, code: codeInternal,
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "batch access refused", kind: callBatch, status: http.StatusBadRequest, code: codeDenied,
			wantReason: objectstore.ReasonDenied,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, store, first := seeded(t)

			if tt.kind == callFull {
				env.advance(deltaset.DefaultReconcileEvery) // the next pass is a full read
			}

			env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 0))
			env.spy.arm(&fault{kind: tt.kind, status: tt.status, code: tt.code})

			failed := getFile(t, store, first.etag)

			var fetch *objectstore.FetchError

			require.ErrorAs(t, failed.err, &fetch)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.Equal(t, tt.wantThrottled, fetch.Throttled)
			assert.Equal(t, tt.wantRetryable, fetch.Retryable)

			env.spy.arm(nil)

			next := getFile(t, store, first.etag)
			require.NoError(t, next.err)
			assert.Equal(t, "a2", next.flags["a"], "the next pass works and has the change")
			assert.Equal(t, "b-def", next.flags["b"])
		})
	}
}

func TestStore_Get_FailureKeepsState(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	env.spy.arm(&fault{kind: callIndex, status: http.StatusInternalServerError, code: codeInternal})

	failed := getFile(t, store, first.etag)
	require.Error(t, failed.err)

	env.spy.arm(nil)

	again := getFile(t, store, first.etag)
	assert.True(t, again.notModified, "the held file is the one before the failure")
}

func TestStore_Get_Tables(t *testing.T) {
	t.Parallel()

	t.Run("a missing table is not found", func(t *testing.T) {
		t.Parallel()

		env := newBareEnv(t)

		got := getFile(t, env.storeOn(t), "")
		require.ErrorIs(t, got.err, objectstore.ErrNotFound)
	})

	t.Run("a table that goes away keeps the state and is not found", func(t *testing.T) {
		t.Parallel()

		env, store, first := seeded(t)
		env.srv.DeleteTable(deltaTable)

		got := getFile(t, store, first.etag)
		require.ErrorIs(t, got.err, objectstore.ErrNotFound)
	})

	t.Run("a table of its own name", func(t *testing.T) {
		t.Parallel()

		env := newBareEnv(t)
		env.srv.CreateTable("my_flags", singleTable())
		require.NoError(t, env.srv.Put("my_flags", flagItem(deltaFileKey, "a", "a-def", at(updBase), 0)))

		got := getFile(t, env.storeOn(t, dynamostore.WithTable("my_flags")), "")
		require.NoError(t, got.err)
		assert.Equal(t, map[string]string{"a": "a-def"}, got.flags)
	})
}

func TestStore_Get_StoreClock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		strip        bool
		wantSupplied bool
	}{
		{name: "the Date header is the store time", wantSupplied: true},
		{name: "no Date header", strip: true, wantSupplied: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.spy.setStripDate(tt.strip)
			env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))

			store := env.storeOn(t)
			require.NoError(t, getFile(t, store, "").err)

			stats := store.Stats()
			require.Len(t, stats, 1)
			assert.Equal(t, deltaFileKey, stats[0].Key)
			assert.Equal(t, tt.wantSupplied, stats[0].Stats.StoreNowSupplied)
		})
	}
}

func TestStore_Get_Cancelled(t *testing.T) {
	t.Parallel()

	env := newDeltaEnv(t)
	env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))
	env.srv.StallFrom(1)

	store := env.storeOn(t)
	ctx, cancel := context.WithCancel(t.Context())

	reached := env.srv.Reached(1)
	done := make(chan error, 1)

	go func() {
		_, err := store.Get(ctx, objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})
		done <- err
	}()

	<-reached
	cancel()

	err := <-done
	require.ErrorIs(t, err, context.Canceled)

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
}

func TestStore_Get_Logs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantLines map[string]int
		setup     func(t *testing.T, env *deltaEnv)
		name      string
	}{
		{
			name: "an item without update time is warned about once",
			setup: func(t *testing.T, env *deltaEnv) {
				t.Helper()
				env.put(t, flagItem(deltaFileKey, "x", secret(), "", 0))
			},
			wantLines: map[string]int{"without an update time": 1},
		},
		{
			name: "an item in the future of the store clock is warned about once",
			setup: func(t *testing.T, env *deltaEnv) {
				t.Helper()
				env.put(t, flagItem(deltaFileKey, "x", secret(), at(updBase+365*24*60*60_000), 0))
			},
			wantLines: map[string]int{"in the future": 1},
		},
		{
			name: "items that are left out are logged once",
			setup: func(t *testing.T, env *deltaEnv) {
				t.Helper()
				env.put(t, `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#bin"},"upd":{"N":"`+at(updBase)+`"},`+
					`"def":{"M":{"blob":{"B":"AAEC"}}}}`)
				env.put(t, flagItem(deltaFileKey, "", secret(), at(updBase), 0))
			},
			wantLines: map[string]int{"are left out": 1},
		},
		{
			name:      "a healthy file logs nothing",
			setup:     func(*testing.T, *deltaEnv) {},
			wantLines: map[string]int{"dynamodb file": 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.put(t, flagItem(deltaFileKey, "a", "a-def", at(updBase), 0))
			tt.setup(t, env)

			out := &lockedBuffer{}
			logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))

			store, err := dynamostore.New(direct{client: env.client}, connName, logger,
				dynamostore.WithTiming(deltaset.Config{Elapsed: env.now}))
			require.NoError(t, err)

			first := getFile(t, store, "")
			require.NoError(t, first.err)

			again := getFile(t, store, first.etag) // the same state again logs nothing more
			require.True(t, again.notModified || again.err == nil)

			for text, want := range tt.wantLines {
				assert.Equal(t, want, strings.Count(out.String(), text), text)
			}

			assert.NotContains(t, out.String(), secret())
			assert.NotContains(t, out.String(), "a-def")
			assert.NotContains(t, out.String(), "AKIA")
			assert.Equal(t, strings.Count(out.String(), "\n"), strings.Count(out.String(), `"component":"dynamostore"`))
		})
	}
}

func TestStore_Get_StoreClockLost(t *testing.T) {
	t.Parallel()

	env, _, first := seeded(t)
	_ = first

	out := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug}))

	store, err := dynamostore.New(direct{client: env.client}, connName, logger,
		dynamostore.WithTiming(deltaset.Config{Elapsed: env.now}))
	require.NoError(t, err)

	got := getFile(t, store, "")
	require.NoError(t, got.err)

	env.spy.setStripDate(true)
	env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 0))
	require.NoError(t, getFile(t, store, got.etag).err)

	assert.Equal(t, 1, strings.Count(out.String(), "carry no usable Date header"))
}

func TestStore_Get_LeftOut(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)

	env.put(t, `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#a"},"upd":{"N":"`+at(updLater)+`"},`+
		`"def":{"M":{"blob":{"B":"AAEC"}}}}`)

	second := getFile(t, store, first.etag)
	require.NoError(t, second.err)
	assert.True(t, second.notModified, "a definition that JSON cannot hold keeps the held flag, so nothing changed")

	// a full read keeps it too; a store that holds none leaves the flag out
	env.advance(deltaset.DefaultReconcileEvery)

	third := getFile(t, store, second.etag)
	require.NoError(t, third.err)
	assert.True(t, third.notModified)

	cold := getFile(t, env.storeOn(t), "")
	require.NoError(t, cold.err)
	assert.NotContains(t, cold.flags, "a")
	assert.Equal(t, "b-def", cold.flags["b"])
}

func TestStore_Get_Request(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		name       string
		key        string
		version    string
		wantReason string
		limit      int64
		wantFlags  int
	}{
		{name: "the file", key: deltaKey, limit: bodyLimit, wantFlags: 3},
		{
			name: "no file suffix", key: deltaFileKey, limit: bodyLimit, wantErr: dynamostore.ErrFileRefused,
			wantReason: objectstore.ReasonDenied,
		},
		{
			name: "no file name", key: ".json", limit: bodyLimit, wantErr: dynamostore.ErrFileRefused,
			wantReason: objectstore.ReasonDenied,
		},
		{name: "a version", key: deltaKey, version: "v1", limit: bodyLimit, wantErr: objectstore.ErrNotFound},
		{name: "over the limit", key: deltaKey, limit: 5, wantErr: objectstore.ErrTooLarge},
		{name: "a file that is not there is empty", key: "other.json", limit: bodyLimit},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, store, _ := seeded(t)

			got, err := store.Get(
				t.Context(),
				objectstore.GetRequest{Key: tt.key, VersionID: tt.version, Limit: tt.limit},
			)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				var fetch *objectstore.FetchError
				if tt.wantReason != "" {
					require.ErrorAs(t, err, &fetch)
					assert.Equal(t, tt.wantReason, fetch.Reason)
				}

				return
			}

			require.NoError(t, err)
			assert.Len(t, decode(t, got.Bytes), tt.wantFlags)

			if tt.wantFlags > 0 {
				assert.Equal(t, time.UnixMilli(updBase).UTC(), got.Modified)
			}
		})
	}
}

func TestStore_Get_Provider(t *testing.T) {
	t.Parallel()

	store, err := dynamostore.New(failingProvider{}, connName, nil)
	require.NoError(t, err)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.Equal(t, "DynamoDBStore{"+connName+"}", fmt.Sprintf("%v", store))
}

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		opts    []dynamostore.Option
	}{
		{name: "defaults"},
		{name: "options", opts: []dynamostore.Option{
			dynamostore.WithTable("t_1"), dynamostore.WithRequestTimeout(time.Second),
			dynamostore.WithRequestTimeout(0), dynamostore.WithBackoff(nil), dynamostore.WithTable(""),
		}},
		{
			name: "a table DynamoDB refuses", opts: []dynamostore.Option{dynamostore.WithTable("a b")},
			wantErr: dynamostore.ErrTableRefused,
		},
		{
			name:    "a negative overlap",
			opts:    []dynamostore.Option{dynamostore.WithTiming(deltaset.Config{Overlap: -1})},
			wantErr: deltaset.ErrInvalidConfig,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := dynamostore.New(failingProvider{}, connName, nil, tt.opts...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, store)
		})
	}
}

// failingProvider has no client for the connection.
type failingProvider struct{}

var errNoClient = errors.New("no such connection")

func (failingProvider) DynamoDB(context.Context, string) (*dynamodb.Client, error) {
	return nil, errNoClient
}

const (
	retainA    = "retain-a"
	retainB    = "retain-b"
	retainKeyA = retainA + ".json"
	retainKeyB = retainB + ".json"
)

// Retain drops the state of the files that are not named: they are no longer shown by Stats, and a file that comes back
// starts with a full read. Keys that are no file are ignored.
func TestStore_Retain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		keep      []string
		wantFiles []string
		wantDelta int
	}{
		{name: "one file kept", keep: []string{retainKeyA}, wantFiles: []string{retainA}},
		{
			name:      "both kept",
			keep:      []string{retainKeyA, retainKeyB},
			wantFiles: []string{retainA, retainB},
			wantDelta: 1,
		},
		{
			name:      "keys that are no file are ignored",
			keep:      []string{retainKeyA, retainB + ".yaml", ""},
			wantFiles: []string{retainA},
		},
		{name: "nothing kept", keep: nil, wantFiles: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.put(t, flagItem(retainA, "a", "1", at(updBase), 0))
			env.put(t, flagItem(retainB, "b", "2", at(updBase), 0))

			store := env.storeOn(t)

			for _, key := range []string{retainKeyA, retainKeyB} {
				_, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: bodyLimit})
				require.NoError(t, err)
			}

			store.Retain(tt.keep)

			files := make([]string, 0, len(store.Stats()))
			for _, one := range store.Stats() {
				files = append(files, one.Key)
			}

			assert.ElementsMatch(t, tt.wantFiles, files)

			// a dropped file is read in full again, with no ETag the store remembers
			got, err := store.Get(t.Context(), objectstore.GetRequest{Key: retainKeyB, Limit: bodyLimit})
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"b": "2"}, decode(t, got.Bytes))

			for _, one := range store.Stats() {
				if one.Key == retainB {
					assert.Equal(t, 1, one.Stats.FullPasses)
					assert.Equal(t, tt.wantDelta, one.Stats.DeltaPasses)
				}
			}
		})
	}
}

// A page of a Query that carries a LastEvaluatedKey although no item follows (a page boundary on the end of the data)
// is followed by an empty page: the read ends with the right content, in a full read and in a delta read.
func TestStore_Get_EmptyLastPage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		kind string
	}{
		{name: "full read", kind: callFull},
		{name: "delta read", kind: callIndex},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.put(t, flagItem(deltaFileKey, "a", "one", at(updBase), 0))
			env.put(t, flagItem(deltaFileKey, "b", "two", at(updBase), 0))

			store := env.storeOn(t)

			want := map[string]string{"a": "one", "b": "two"}

			if tt.kind == callFull {
				env.spy.setCursor(callFull)
			}

			first := getFile(t, store, "")
			require.NoError(t, first.err)
			assert.Equal(t, want, first.flags)

			if tt.kind == callIndex {
				env.put(t, flagItem(deltaFileKey, "c", "three", at(updLater), 0))
				env.spy.setCursor(callIndex)

				want["c"] = "three"
			}

			second := getFile(t, store, first.etag)
			require.NoError(t, second.err)
			assert.Equal(t, 1, env.spy.cursorsAdded())

			if tt.kind == callIndex {
				assert.Equal(t, want, second.flags)
			} else {
				assert.True(t, second.notModified)
			}

			stats := store.Stats()
			require.Len(t, stats, 1)
			assert.Equal(t, 1, stats[0].Stats.FullPasses)
			assert.Equal(t, 1, stats[0].Stats.DeltaPasses)
		})
	}
}

func secret() string {
	return testsecret.Decode("cGxhbnRlZC1mbGFnLXRleHQtNDcxMQ==")
}
