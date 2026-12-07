package dynamostore_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

const (
	flagADef = "a-def"
	minuteMs = int64(60_000)
	// unreadableFormat is the item of flag a that the store cannot read (a binary attribute), with an update time.
	unreadableFormat = `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#a"},"upd":{"N":"%s"},"def":{"M":{"blob":{"B":"AAEC"}}}}`
)

func unreadableA(upd int64) string {
	return strings.Replace(unreadableFormat, "%s", at(upd), 1)
}

// orElse is the pass itself, or the earlier pass whose content it still has when it was not modified.
func (p pass) orElse(earlier pass) pass {
	if p.notModified {
		return earlier
	}

	return p
}

func storeTime(env *deltaEnv, ms int64) { env.srv.SetDate(time.UnixMilli(ms)) }

// A write at the update time the store holds (a higher revision, a live item over a tombstone) is read at the next
// poll while the item is inside the overlap of the store time; older than that, an item it holds is not read again and
// the write is seen at the next full read. With no store time nothing is skipped.
func TestStore_Get_SameUpdateRewrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantFlag      string
		storeAt       int64
		wantBatchRead int
		strip         bool
		tombstone     bool
	}{
		{
			name: "inside the overlap a higher revision is read", storeAt: updLater + minuteMs,
			wantFlag: "a2", wantBatchRead: 1,
		},
		{
			name: "inside the overlap a live item over a tombstone is read", storeAt: updLater + minuteMs,
			tombstone: true, wantFlag: "a2", wantBatchRead: 1,
		},
		{name: "past the overlap it is the full read that sees it", storeAt: updLater + 3*minuteMs, wantFlag: "a1"},
		{
			name: "with no store time nothing is skipped", storeAt: updLater + 3*minuteMs, strip: true,
			wantFlag: "a2", wantBatchRead: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, store, first := seeded(t)
			storeTime(env, tt.storeAt)

			env.put(t, flagItem(deltaFileKey, "a", "a1", at(updLater), 0))

			held := getFile(t, store, first.etag)
			require.NoError(t, held.err)
			require.Equal(t, "a1", held.flags["a"])

			if tt.tombstone {
				env.put(t, tombItem(deltaFileKey, "a", at(updLater)))

				held = getFile(t, store, held.etag)
				require.NoError(t, held.err)
				require.NotContains(t, held.flags, "a")
			}

			env.spy.setStripDate(tt.strip)
			env.put(t, flagItem(deltaFileKey, "a", "a2", at(updLater), 1))

			before := len(requestsOf(env, targetBatch))
			next := getFile(t, store, held.etag)
			require.NoError(t, next.err)

			assert.Equal(t, tt.wantFlag, next.orElse(held).flags["a"])
			assert.Equal(t, tt.wantBatchRead, len(requestsOf(env, targetBatch))-before)

			env.advance(deltaset.DefaultReconcileEvery)

			full := getFile(t, store, next.etag)
			require.NoError(t, full.err)
			assert.Equal(t, "a2", full.orElse(next).flags["a"], "the full read sees it in every case")
		})
	}
}

// An idle poll reads no item once the items are older than the overlap of the store time; before that it reads them
// again at every poll.
func TestStore_Get_IdlePollByStoreTime(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)
	storeTime(env, updBase+minuteMs)

	second := getFile(t, store, first.etag)
	require.True(t, second.notModified)
	require.Len(t, requestsOf(env, targetBatch), 1, "inside the overlap the items are read again")
	assert.Equal(t, 3, requestsOf(env, targetBatch)[0].Keys)

	storeTime(env, updBase+3*minuteMs)

	for range 3 {
		require.True(t, getFile(t, store, first.etag).notModified)
	}

	assert.Len(t, requestsOf(env, targetBatch), 1, "past the overlap an idle poll is one Query and no batch read")
}

// An unreadable item that is the newest is read once, not at every poll: its update time moves the sync mark and the
// store remembers it is unreadable at that update time.
func TestStore_Get_UnreadableIsNotReadForEver(t *testing.T) {
	t.Parallel()

	env, store, first := seeded(t)
	env.put(t, unreadableA(updLater))

	etag := first.etag

	const polls = 5

	for range polls {
		got := getFile(t, store, etag)
		require.NoError(t, got.err)
		require.True(t, got.notModified, "the held definition stays")
	}

	assert.Len(t, requestsOf(env, targetBatch), 1, "one batch read for the unreadable item, then none")
}

// A fix of an unreadable item is served: with a newer update time at once, with the same one while it is inside the
// overlap, and with the same one past the overlap at the next full read.
func TestStore_Get_UnreadableFix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantAtOnce string
		storeAt    int64
		fixAt      int64
	}{
		{
			name: "a newer update time", storeAt: updLater + 3*minuteMs, fixAt: updLater + minuteMs,
			wantAtOnce: "a-fixed",
		},
		{
			name: "the same update time inside the overlap", storeAt: updLater + minuteMs, fixAt: updLater,
			wantAtOnce: "a-fixed",
		},
		{
			name: "the same update time past the overlap", storeAt: updLater + 3*minuteMs, fixAt: updLater,
			wantAtOnce: flagADef,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, store, first := seeded(t)
			storeTime(env, tt.storeAt)
			env.put(t, unreadableA(updLater))

			broken := getFile(t, store, first.etag)
			require.True(t, broken.notModified)

			env.put(t, flagItem(deltaFileKey, "a", "a-fixed", at(tt.fixAt), 0))

			fixed := getFile(t, store, first.etag)
			require.NoError(t, fixed.err)

			assert.Equal(t, tt.wantAtOnce, fixed.orElse(first).flags["a"])

			env.advance(deltaset.DefaultReconcileEvery)

			full := getFile(t, store, first.etag)
			require.NoError(t, full.err)
			assert.Equal(t, "a-fixed", full.orElse(fixed).flags["a"], "the full read sees every fix")
		})
	}
}

// A deleted unreadable item leaves the count of the log at once when a delta shows its tombstone, and at the next full
// read when it was removed with no trace.
func TestStore_Get_UnreadableDeleted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		tombstone       bool
		wantClearedFast int
	}{
		{name: "a tombstone is seen by the delta", tombstone: true, wantClearedFast: 1},
		{name: "a hard delete is seen by the full read", wantClearedFast: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDeltaEnv(t)
			env.put(t, flagItem(deltaFileKey, "a", flagADef, at(updBase), 0))
			env.put(t, flagItem(deltaFileKey, "b", "b-def", at(updBase), 0))

			store, out := loggedStore(t, env)
			first := getFile(t, store, "")
			require.NoError(t, first.err)

			env.put(t, unreadableA(updLater))

			broken := getFile(t, store, first.etag)
			require.True(t, broken.notModified)
			require.Equal(t, 1, strings.Count(out.String(), "cannot hold are not read"))
			assert.Equal(t, 1, statsOf(t, store).UnreadableItems, "the stats say what the log says")

			if tt.tombstone {
				env.put(t, tombItem(deltaFileKey, "a", at(updLater+minuteMs)))
			} else {
				require.NoError(t, env.srv.Delete(deltaTable, `{"pk":{"S":"v1#flags"},"sk":{"S":"flag#a"}}`))
			}

			delta := getFile(t, store, first.etag)
			require.NoError(t, delta.err)
			assert.Equal(t, tt.wantClearedFast, strings.Count(out.String(), "can be read again"))
			assert.Equal(t, 1-tt.wantClearedFast, statsOf(t, store).UnreadableItems, "the stats say what the log says")

			env.advance(deltaset.DefaultReconcileEvery)

			full := getFile(t, store, first.etag)
			require.NoError(t, full.err)
			assert.NotContains(t, full.flags, "a")
			assert.Equal(t, 1, strings.Count(out.String(), "can be read again"))
			assert.Zero(t, statsOf(t, store).UnreadableItems)
		})
	}
}
