package admintest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// The keys of the cases, as the tests of the import name them.
const (
	liveKey        = "semaphore:segment:{vip}"
	versionKey     = "semaphore:segment:vip:version"
	runToken       = "t1"
	tmpKey         = liveKey + ":import:" + runToken + ":new"
	oldKey         = liveKey + ":import:" + runToken + ":old"
	lockKey        = liveKey + ":import:lock"
	committedKey   = liveKey + ":import:committed"
	sourceKey      = liveKey + ":import:source"
	lastKey        = liveKey + ":import:last"
	memberPrefix   = "semaphore:segment:members:"
	memberJunk     = "junk"
	countLimit     = 10
	metaFirst      = 4
	applyKept      = 5
	applyRefused   = 3
	unlinkKeys     = 2500
	unlinkCommands = 3
	unlinkBatch    = 1000
	unlinkRefused  = 2
	metaStamp      = "2026-12-09T10:00:00Z"
	modeLookup     = "lookup"
	layoutSet      = "set"
	metaAdded      = 3
)

// errVisited is the error that a visitor returns to show that it was called.
var errVisited = errors.New("visited")

// CaseFunc is the body of a case: it does the work on a store and returns a text.
type CaseFunc func(ctx context.Context, tb testing.TB, store segmentadmin.Store) string

// StoreCase is one behaviour that every store has: Run does it on a store and returns a text, that is Want.
type StoreCase struct {
	Run  CaseFunc
	Name string
	Want string
}

// StoreCases are the behaviours that every Store must have, each as a function of the store that returns a text.
func StoreCases() []StoreCase {
	return []StoreCase{
		{Name: "ping", Want: "ok", Run: casePing},
		{Name: "sadd counts the new members and sets the expiry", Want: "2 1 true ttl=true", Run: caseSAdd},
		{Name: "srem and scard", Want: "1 1", Run: caseSRem},
		{Name: "commit puts the new set live and keeps the old one", Want: "0 1 true false", Run: caseCommit},
		{Name: "commit without a live key", Want: "0 1", Run: caseCommitNoLive},
		{
			Name: "commit refused when the lock is not the run's", Want: "1 live=3 old=false",
			Run: caseCommitRefused(false, "other", false),
		},
		{
			Name: "commit refused when the temporary key is gone", Want: "2 live=3 old=false",
			Run: caseCommitRefused(false, runToken, true),
		},
		{
			Name: "commit refused when the cardinality differs", Want: "3 live=3 old=false",
			Run: caseCommitRefused(true, runToken, false),
		},
		{Name: "the same swap sent twice is answered already committed", Want: "0 then 4 live=1", Run: caseCommitTwice},
		{
			Name: "a batch after the first never recreates the temporary key", Want: "later=2 exists=false again=1",
			Run: caseStageLater,
		},
		{
			Name: "an edit is refused while the import lock is held",
			Want: "2 false 1 refused=true card=1",
			Run:  caseEdit,
		},
		{
			Name: "a swap sent again after the lock was taken is still answered already committed",
			Want: "0 then 4", Run: caseCommitAfterTakeover,
		},
		{Name: "the lock is idempotent by its token", Want: "first=true again=true other=false", Run: caseLockAgain},
		{
			Name: "a claim of a run without the lock removes nothing",
			Want: "foreign=false stale=true owned=true after=false " + tmpKey,
			Run:  caseClaim,
		},
		{Name: "commit of an empty import removes the live key", Want: "0 false", Run: caseCommitEmpty},
		{
			Name: "lock is taken once and released by its holder only",
			Want: "true false t1 locked=false last=false",
			Run:  caseLock,
		},
		{
			Name: "a batch is refused when the lock is not the run's",
			Want: "0 result=1 exists=false",
			Run:  caseStageLost,
		},
		{Name: "unlink counts what existed", Want: "1 false", Run: caseUnlink},
		{Name: "values", Want: "v true  false", Run: caseValues},
		{Name: "member keys are created once and counted by prefix", Want: "2 1 2 false 1 true", Run: caseKeys},
		{
			Name: "a hash and a set are keys like the others for a scan, a ttl and an unlink",
			Want: "keys=a,m,s ttl=true,0 removed=1 left=a,s gone=false", Run: caseHashKey,
		},
		{Name: "a missing key has no ttl", Want: "false 0", Run: caseMissing},
		{
			Name: "the members of a set are read by cursor", Want: "a,b,c,d,e missing=0", Run: caseEachMember,
		},
		{Name: "the keys under a prefix are read by cursor", Want: "a,b,c", Run: caseEachKey},
		{
			Name: "a run of batches is applied only while the lock holds the token",
			Want: "added=3 held=true removed=1 held=true card=2 foreign=0 held=false", Run: caseApply,
		},
		{
			Name: "the metadata counts its version and keeps the members",
			Want: "1 2 3 members=3 then=false layout=set mode=lookup missing=false", Run: caseMeta,
		},
		{
			Name: "the metadata counts a set at the write", Want: "members=3 known=true", Run: caseMetaCount,
		},
		{
			Name: "the pending mark is cleared only by its own id",
			Want: "set=one other=one wrong=one right=none late=none", Run: casePending,
		},
		{
			Name: "a value is set at a version of the metadata only",
			Want: "absent0=true absent1=false zero=false next=false one=true pendingOnly0=false pendingOnly1=false value=z",
			Run:  caseSource,
		},
	}
}

func caseSource(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	const (
		meta    = liveKey + ":src-meta"
		target  = liveKey + ":src-target"
		pending = liveKey + ":src-pending"
	)

	_, _, err := store.Unlink(ctx, meta, target, pending) // a run of the contract on a shared server starts clean
	require.NoError(tb, err)

	tb.Cleanup(func() { _, _, _ = store.Unlink(context.WithoutCancel(ctx), meta, target, pending) })

	set := func(metaKey string, version int64, value string) bool {
		wrote, setErr := store.SetValueAtVersion(ctx, metaKey, target, value, version)
		require.NoError(tb, setErr)

		return wrote
	}

	absent0 := set(meta, 0, "x") // no metadata key: only version zero matches
	absent1 := set(meta, 1, "y")

	_, err = store.WriteMeta(ctx, meta, &segmentadmin.MetaWrite{
		UpdatedAt: metaStamp, Layout: layoutSet, Mode: modeLookup, Members: metaFirst, HasMembers: true,
	})
	require.NoError(tb, err)

	zero := set(meta, 0, "y")         // a hash that exists never matches zero
	next := set(meta, metaAdded, "y") // a version that was never recorded
	one := set(meta, 1, "z")

	_, err = store.SetPending(ctx, pending, "id")
	require.NoError(tb, err)

	pendingOnly0 := set(pending, 0, "y") // a hash with only a mark is a change under way, not a missing record
	pendingOnly1 := set(pending, 1, "y")

	value, _, err := store.Value(ctx, target)
	require.NoError(tb, err)

	return fmt.Sprintf("absent0=%t absent1=%t zero=%t next=%t one=%t pendingOnly0=%t pendingOnly1=%t value=%s",
		absent0, absent1, zero, next, one, pendingOnly0, pendingOnly1, value)
}

func casePing(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	err := store.Ping(ctx)
	require.NoError(tb, err)

	return "ok"
}

func caseSAdd(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	first, err := store.SAdd(ctx, liveKey, []string{"a", "b"}, time.Hour)
	require.NoError(tb, err)

	second, err := store.SAdd(ctx, liveKey, []string{"b", "c"}, 0)
	require.NoError(tb, err)

	exists, ttl, err := store.KeyTTL(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %d %t ttl=%t", first, second, exists, ttl > 0)
}

func caseSRem(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SAdd(ctx, liveKey, []string{"a", "b"}, 0)
	require.NoError(tb, err)

	removed, err := store.SRem(ctx, liveKey, []string{"a", "zz"})
	require.NoError(tb, err)

	card, err := store.SCard(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %d", removed, card)
}

func tokenCommit(want int64, token string, empty bool) *segmentadmin.Commit {
	return &segmentadmin.Commit{
		Lock:      lockKey,
		Tmp:       tmpKey,
		Live:      liveKey,
		Old:       oldKey,
		Committed: committedKey,
		Source:    sourceKey,
		Token:     token,
		Want:      want,
		OldTTL:    time.Hour,
		Empty:     empty,
	}
}

// stage takes the lock and writes the members of a temporary key, as an import does.
func stage(ctx context.Context, tb testing.TB, store segmentadmin.Store, members ...string) {
	tb.Helper()

	ok, err := store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)
	require.True(tb, ok, "lock")

	_, result, err := store.StageAdd(ctx, lockKey, tmpKey, runToken, members, time.Hour, true)
	require.NoError(tb, err)
	require.Equal(tb, segmentadmin.Staged, result, "stage")
}

func caseCommit(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SAdd(ctx, liveKey, []string{"a", "b", "c"}, 0)
	require.NoError(tb, err)

	stage(ctx, tb, store, "b")

	result, _, err := store.Commit(ctx, tokenCommit(1, runToken, false))
	require.NoError(tb, err)

	live, err := store.SCard(ctx, liveKey)
	require.NoError(tb, err)

	oldExists, oldTTL, err := store.KeyTTL(ctx, oldKey)
	require.NoError(tb, err)

	_, liveTTL, err := store.KeyTTL(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %d %t %t", result, live, oldExists && oldTTL > 0, liveTTL > 0)
}

func caseCommitNoLive(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	stage(ctx, tb, store, "b")

	result, _, err := store.Commit(ctx, tokenCommit(1, runToken, false))
	require.NoError(tb, err)

	card, err := store.SCard(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %d", result, card)
}

// caseCommitRefused runs a commit that must not change anything and returns its result and the live cardinality.
// With mismatch the swap wants one member more than the temporary key holds.
func caseCommitRefused(mismatch bool, token string, drop bool) CaseFunc {
	return func(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
		tb.Helper()

		want := int64(1)
		if mismatch {
			want++
		}

		_, err := store.SAdd(ctx, liveKey, []string{"a", "b", "c"}, 0)
		require.NoError(tb, err)

		stage(ctx, tb, store, "b")

		if drop {
			_, _, err = store.Unlink(ctx, tmpKey)
			require.NoError(tb, err)
		}

		result, _, err := store.Commit(ctx, tokenCommit(want, token, false))
		require.NoError(tb, err)

		live, err := store.SCard(ctx, liveKey)
		require.NoError(tb, err)

		oldExists, _, err := store.KeyTTL(ctx, oldKey)
		require.NoError(tb, err)

		return fmt.Sprintf("%d live=%d old=%t", result, live, oldExists)
	}
}

// caseCommitTwice sends the swap of one run twice, as a client does after a lost reply.
func caseCommitTwice(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SAdd(ctx, liveKey, []string{"a", "b", "c"}, 0)
	require.NoError(tb, err)

	stage(ctx, tb, store, "b")

	first, _, err := store.Commit(ctx, tokenCommit(1, runToken, false))
	require.NoError(tb, err)

	second, _, err := store.Commit(ctx, tokenCommit(1, runToken, false))
	require.NoError(tb, err)

	live, err := store.SCard(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d then %d live=%d", first, second, live)
}

// caseStageLater sends a batch after the first one found the temporary key gone, and a first batch again.
func caseStageLater(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	stage(ctx, tb, store, "a", "b")

	_, _, err := store.Unlink(ctx, tmpKey)
	require.NoError(tb, err)

	_, later, err := store.StageAdd(ctx, lockKey, tmpKey, runToken, []string{"c"}, time.Hour, false)
	require.NoError(tb, err)

	exists, _, err := store.KeyTTL(ctx, tmpKey)
	require.NoError(tb, err)

	again, _, err := store.StageAdd(ctx, lockKey, tmpKey, runToken, []string{"c"}, time.Hour, true)
	require.NoError(tb, err)

	return fmt.Sprintf("later=%d exists=%t again=%d", later, exists, again)
}

// caseEdit edits the live set, then again while the import lock is held.
func caseEdit(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	added, locked, err := store.EditSet(ctx, lockKey, liveKey, []string{"a", "b"}, false)
	require.NoError(tb, err)

	removed, _, err := store.EditSet(ctx, lockKey, liveKey, []string{"a", "zz"}, true)
	require.NoError(tb, err)

	_, err = store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)

	_, refused, err := store.EditSet(ctx, lockKey, liveKey, []string{"c"}, false)
	require.NoError(tb, err)

	card, err := store.SCard(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %t %d refused=%t card=%d", added, locked, removed, refused, card)
}

// caseCommitAfterTakeover sends the swap of a run again after its lock was taken by another Run: the answer is still
// that the swap was applied, because the token is checked in the committed key before the lock.
func caseCommitAfterTakeover(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	stage(ctx, tb, store, "b")

	first, _, err := store.Commit(ctx, tokenCommit(1, runToken, false))
	require.NoError(tb, err)

	err = store.SetValue(ctx, lockKey, "other") // the lock is taken
	require.NoError(tb, err)

	again, _, err := store.Commit(ctx, tokenCommit(1, runToken, false))
	require.NoError(tb, err)

	return fmt.Sprintf("%d then %d", first, again)
}

// caseLockAgain takes the lock twice with the token, then with another one, and claims the temporary key.
func caseLockAgain(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	first, err := store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)

	again, err := store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)

	other, err := store.Lock(ctx, lockKey, "other", time.Hour)
	require.NoError(tb, err)

	return fmt.Sprintf("first=%t again=%t other=%t", first, again, other)
}

// caseClaim claims with the lock, removing a stale key, then claims without it and removes nothing.
func caseClaim(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	stale := liveKey + ":import:dead:new"

	_, err := store.SAdd(ctx, stale, []string{memberJunk}, time.Hour)
	require.NoError(tb, err)

	_, err = store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)

	foreign, err := store.Claim(ctx, lockKey, lastKey, stale, tmpKey, "other") // not the holder: nothing happens
	require.NoError(tb, err)

	staleThere, _, err := store.KeyTTL(ctx, stale)
	require.NoError(tb, err)

	owned, err := store.Claim(ctx, lockKey, lastKey, stale, tmpKey, runToken)
	require.NoError(tb, err)

	staleAfter, _, err := store.KeyTTL(ctx, stale)
	require.NoError(tb, err)

	last, _, err := store.Value(ctx, lastKey)
	require.NoError(tb, err)

	return fmt.Sprintf("foreign=%t stale=%t owned=%t after=%t %s", foreign, staleThere, owned, staleAfter, last)
}

func caseCommitEmpty(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SAdd(ctx, liveKey, []string{"a"}, 0)
	require.NoError(tb, err)

	ok, err := store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)
	require.True(tb, ok, "lock")

	result, _, err := store.Commit(ctx, tokenCommit(0, runToken, true))
	require.NoError(tb, err)

	exists, _, err := store.KeyTTL(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %t", result, exists)
}

func caseLock(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	first, err := store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)

	second, err := store.Lock(ctx, lockKey, "other", time.Hour)
	require.NoError(tb, err)

	err = store.SetValue(ctx, lastKey, tmpKey)
	require.NoError(tb, err)

	err = store.Unlock(ctx, lockKey, lastKey, committedKey, "other") // not the holder: nothing is removed
	require.NoError(tb, err)

	held, _, err := store.Value(ctx, lockKey)
	require.NoError(tb, err)

	err = store.Unlock(ctx, lockKey, lastKey, committedKey, runToken)
	require.NoError(tb, err)

	_, stillLocked, err := store.Value(ctx, lockKey)
	require.NoError(tb, err)

	_, stillLast, err := store.Value(ctx, lastKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%t %t %s locked=%t last=%t", first, second, held, stillLocked, stillLast)
}

func caseStageLost(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	ok, err := store.Lock(ctx, lockKey, "other", time.Hour)
	require.NoError(tb, err)
	require.True(tb, ok, "lock")

	added, result, err := store.StageAdd(ctx, lockKey, tmpKey, runToken, []string{"a"}, time.Hour, true)
	require.NoError(tb, err)

	exists, _, err := store.KeyTTL(ctx, tmpKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d result=%d exists=%t", added, result, exists)
}

func caseUnlink(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SAdd(ctx, liveKey, []string{"a"}, 0)
	require.NoError(tb, err)

	removed, fell, err := store.Unlink(ctx, liveKey, oldKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %t", removed, fell)
}

func caseValues(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	err := store.SetValue(ctx, versionKey, "v")
	require.NoError(tb, err)

	val, ok, err := store.Value(ctx, versionKey)
	require.NoError(tb, err)

	none, found, err := store.Value(ctx, versionKey+"x")
	require.NoError(tb, err)

	return fmt.Sprintf("%s %t %s %t", val, ok, none, found)
}

func caseKeys(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	first, err := store.SetKeys(ctx, []string{memberPrefix + "a", memberPrefix + "b"})
	require.NoError(tb, err)

	again, err := store.SetKeys(ctx, []string{memberPrefix + "a", memberPrefix + "c"})
	require.NoError(tb, err)

	count, more, err := store.CountKeys(ctx, memberPrefix, countLimit)
	require.NoError(tb, err)

	limited, over, err := store.CountKeys(ctx, memberPrefix, 1)
	require.NoError(tb, err)

	return fmt.Sprintf("%d %d %d %t %d %t", first, again, count-1, more, limited, over)
}

func caseHashKey(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	hashKey := memberPrefix + "m"

	_, err := store.SetKeys(ctx, []string{memberPrefix + "a"})
	require.NoError(tb, err)

	_, err = store.SAdd(ctx, memberPrefix+"s", []string{"x"}, 0)
	require.NoError(tb, err)

	_, err = store.SetPending(ctx, hashKey, "p")
	require.NoError(tb, err)

	scan := func() string {
		var found []string

		scanErr := store.EachKey(ctx, memberPrefix, func(keys []string) error {
			for _, key := range keys {
				found = append(found, strings.TrimPrefix(key, memberPrefix))
			}

			return nil
		})
		require.NoError(tb, scanErr)

		slices.Sort(found)

		return strings.Join(slices.Compact(found), ",")
	}

	before := scan()

	exists, ttl, err := store.KeyTTL(ctx, hashKey)
	require.NoError(tb, err)

	removed, _, err := store.Unlink(ctx, hashKey)
	require.NoError(tb, err)

	_, found, err := store.Fields(ctx, hashKey)
	require.NoError(tb, err)

	left := scan()

	_, _, err = store.Unlink(ctx, memberPrefix+"s") // the cases share a server: leave nothing behind
	require.NoError(tb, err)

	return fmt.Sprintf("keys=%s ttl=%t,%d removed=%d left=%s gone=%t", before, exists, ttl, removed, left, found)
}

func caseMetaCount(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SAdd(ctx, liveKey, []string{"a", "b", "c"}, 0)
	require.NoError(tb, err)

	metaKey := liveKey + ":meta"

	_, err = store.WriteMeta(ctx, metaKey, &segmentadmin.MetaWrite{
		UpdatedAt: metaStamp, Layout: layoutSet, Mode: modeLookup, CountKey: liveKey, Members: metaFirst,
	})
	require.NoError(tb, err)

	fields, ok, err := store.Fields(ctx, metaKey)
	require.NoError(tb, err)

	members := ""

	for _, field := range fields {
		if field.Name == "members" {
			members = field.Value
		}
	}

	return fmt.Sprintf("members=%s known=%t", members, ok)
}

func caseMissing(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	exists, ttl, err := store.KeyTTL(ctx, liveKey)
	require.NoError(tb, err)

	return fmt.Sprintf("%t %d", exists, ttl)
}

func caseEachMember(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SAdd(ctx, liveKey, []string{"a", "b", "c", "d", "e"}, 0)
	require.NoError(tb, err)

	seen := map[string]bool{}

	err = store.EachMember(ctx, liveKey, func(members []string) error {
		for _, member := range members {
			seen[member] = true
		}

		return nil
	})
	require.NoError(tb, err)

	calls := 0

	err = store.EachMember(ctx, liveKey+":none", func([]string) error {
		calls++

		return errVisited // a missing set has no page: the visitor is never called, so this is never returned
	})
	require.NoError(tb, err)

	return fmt.Sprintf("%s missing=%d", strings.Join(slices.Sorted(maps.Keys(seen)), ","), calls)
}

func caseEachKey(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	_, err := store.SetKeys(ctx, []string{memberPrefix + "a", memberPrefix + "b", memberPrefix + "c", "other:x"})
	require.NoError(tb, err)

	seen := map[string]bool{}

	err = store.EachKey(ctx, memberPrefix, func(keys []string) error {
		for _, key := range keys {
			seen[strings.TrimPrefix(key, memberPrefix)] = true
		}

		return nil
	})
	require.NoError(tb, err)

	return strings.Join(slices.Sorted(maps.Keys(seen)), ",")
}

func caseApply(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	held, err := store.Lock(ctx, lockKey, runToken, time.Hour)
	require.NoError(tb, err)
	require.True(tb, held)

	apply := &segmentadmin.Apply{
		Lock: lockKey, Token: runToken, Key: liveKey, Batches: [][]string{{"a", "b"}, {"b", "c"}}, TTL: time.Hour,
	}

	added, ok1, err := store.ApplySet(ctx, apply)
	require.NoError(tb, err)

	apply.Batches, apply.Remove = [][]string{{"a", "zz"}}, true

	removed, ok2, err := store.ApplySet(ctx, apply)
	require.NoError(tb, err)

	card, err := store.SCard(ctx, liveKey)
	require.NoError(tb, err)

	apply.Token, apply.Batches, apply.Remove = "other", [][]string{{"b"}}, false

	foreign, ok3, err := store.ApplySet(ctx, apply)
	require.NoError(tb, err)

	return fmt.Sprintf("added=%d held=%t removed=%d held=%t card=%d foreign=%d held=%t",
		added, ok1, removed, ok2, card, foreign, ok3)
}

func caseMeta(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	const key = liveKey + ":meta"

	write := &segmentadmin.MetaWrite{
		UpdatedAt: metaStamp, Layout: layoutSet, Mode: modeLookup, Members: metaFirst, HasMembers: true,
	}

	one, err := store.WriteMeta(ctx, key, write)
	require.NoError(tb, err)

	write.Members = metaAdded

	two, err := store.WriteMeta(ctx, key, write)
	require.NoError(tb, err)

	mid, _, err := store.Fields(ctx, key)
	require.NoError(tb, err)

	write.HasMembers = false

	three, err := store.WriteMeta(ctx, key, write)
	require.NoError(tb, err)

	fields, found, err := store.Fields(ctx, key)
	require.NoError(tb, err)
	require.True(tb, found)

	got := map[string]string{}
	for _, field := range fields {
		got[field.Name] = field.Value
	}

	_, ok, err := store.Fields(ctx, key+":none")
	require.NoError(tb, err)

	atTwo := ""

	for _, field := range mid {
		if field.Name == "members" {
			atTwo = field.Value
		}
	}

	_, hasMembers := got["members"]

	return fmt.Sprintf("%d %d %d members=%s then=%t layout=%s mode=%s missing=%t",
		one, two, three, atTwo, hasMembers, got["layout"], got["mode"], ok)
}

// pendingHash is the metadata key of the pending case.
const pendingHash = liveKey + ":pending"

func pendingOf(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	fields, _, err := store.Fields(ctx, pendingHash)
	require.NoError(tb, err)

	for _, field := range fields {
		if field.Name == "pending" {
			return field.Value
		}
	}

	return "none"
}

func casePending(ctx context.Context, tb testing.TB, store segmentadmin.Store) string {
	tb.Helper()

	const key = pendingHash

	previous, err := store.SetPending(ctx, key, "one")
	require.NoError(tb, err)
	require.Empty(tb, previous)

	set := pendingOf(ctx, tb, store)

	require.NoError(tb, store.ClearPending(ctx, key, "other"))

	other := pendingOf(ctx, tb, store)
	write := &segmentadmin.MetaWrite{
		UpdatedAt: metaStamp, Layout: layoutSet, Mode: modeLookup, ClearPending: "two",
	}

	_, err = store.WriteMeta(ctx, key, write)
	require.NoError(tb, err)

	wrong := pendingOf(ctx, tb, store)
	write.ClearPending = "one"

	_, err = store.WriteMeta(ctx, key, write)
	require.NoError(tb, err)

	right := pendingOf(ctx, tb, store)

	previous, err = store.SetPending(ctx, key, "late")
	require.NoError(tb, err)
	require.Empty(tb, previous)
	require.NoError(tb, store.ClearPending(ctx, key, "late"))

	return fmt.Sprintf("set=%s other=%s wrong=%s right=%s late=%s", set, other, wrong, right,
		pendingOf(ctx, tb, store))
}

// RunStoreCases runs every case of [StoreCases] as a parallel subtest on a store that newStore makes (it is closed
// when the subtest ends).
func RunStoreCases(t *testing.T, newStore func(t *testing.T) segmentadmin.Store) {
	t.Helper()

	for _, tt := range StoreCases() {
		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()

			store := newStore(t)
			t.Cleanup(store.Close)

			assert.Equal(t, tt.Want, tt.Run(t.Context(), t, store))
		})
	}
}

// RunUnlinkFallback checks that a store whose server has no UNLINK (newStore gets the address of a stub without it)
// removes with DEL, and says so.
func RunUnlinkFallback(t *testing.T, newStore func(t *testing.T, addr string) segmentadmin.Store) {
	t.Helper()

	srv := StartStub(t, true)
	store := newStore(t, srv.Addr())
	t.Cleanup(store.Close)

	_, err := store.SAdd(t.Context(), liveKey, []string{"a"}, 0)
	require.NoError(t, err)

	removed, fell, err := store.Unlink(t.Context(), liveKey)
	require.NoError(t, err)
	assert.Equal(t, int64(1), removed)
	assert.True(t, fell)
}

// RunUnlinkRefused checks that a server that answers UNLINK with an error other than "unknown command" is a failure of
// the store: no fallback to DEL is tried, and the error is [segmentadmin.ErrStore].
func RunUnlinkRefused(t *testing.T, newStore func(t *testing.T, addr string) segmentadmin.Store) {
	t.Helper()

	srv := StartStub(t, false)
	store := newStore(t, srv.Addr())
	t.Cleanup(store.Close)

	_, err := store.SAdd(t.Context(), liveKey, []string{"a"}, 0)
	require.NoError(t, err)

	srv.RefuseUnlink()

	removed, fell, err := store.Unlink(t.Context(), liveKey)
	require.ErrorIs(t, err, segmentadmin.ErrStore)
	assert.Zero(t, removed)
	assert.False(t, fell, "an error of another kind is not the reply of an old server")
}

// RunApplyPartial checks that a batch of a pipeline that the server refuses is an [segmentadmin.ErrStore] and does not
// hide what the other batches changed: the count is that of the batches that ran.
func RunApplyPartial(t *testing.T, newStore func(t *testing.T, addr string) segmentadmin.Store) {
	t.Helper()

	srv := StartStub(t, false)
	store := newStore(t, srv.Addr())
	t.Cleanup(store.Close)

	held, err := store.Lock(t.Context(), lockKey, runToken, time.Hour) // the first EVAL
	require.NoError(t, err)
	require.True(t, held)

	srv.RefuseEval(applyRefused)

	changed, held, err := store.ApplySet(t.Context(), &segmentadmin.Apply{
		Lock: lockKey, Token: runToken, Key: liveKey, TTL: time.Hour,
		Batches: [][]string{{"a", "b"}, {"c"}, {"d", "e", "f"}},
	})
	require.ErrorIs(t, err, segmentadmin.ErrStore)
	assert.Equal(t, [2]any{int64(applyKept), true}, [2]any{changed, held})
}

// RunUnlinkPartial checks that a pipeline of UNLINK commands of which one is refused still reports what the others
// removed, with the error: the keys of the commands that worked are gone.
func RunUnlinkPartial(t *testing.T, newStore func(t *testing.T, addr string) segmentadmin.Store) {
	t.Helper()

	srv := StartStub(t, false)
	store := newStore(t, srv.Addr())
	t.Cleanup(store.Close)

	keys := make([]string, unlinkKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%d", memberPrefix, i)
	}

	_, err := store.SetKeys(t.Context(), keys)
	require.NoError(t, err)

	srv.RefuseUnlinkAt(unlinkRefused)

	removed, fell, err := store.Unlink(t.Context(), keys...)
	require.ErrorIs(t, err, segmentadmin.ErrStore)
	assert.Equal(t, [2]any{int64(unlinkKeys - unlinkBatch), false}, [2]any{removed, fell})
}

// RunUnlinkPipelined checks that many keys go out in a few commands, not one for each key, on a client that is not a
// cluster.
func RunUnlinkPipelined(t *testing.T, newStore func(t *testing.T, addr string) segmentadmin.Store) {
	t.Helper()

	srv := StartStub(t, false)
	store := newStore(t, srv.Addr())
	t.Cleanup(store.Close)

	keys := make([]string, unlinkKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%d", memberPrefix, i)
	}

	_, err := store.SetKeys(t.Context(), keys)
	require.NoError(t, err)

	removed, fell, err := store.Unlink(t.Context(), keys...)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(unlinkKeys), false}, [2]any{removed, fell})
	assert.Equal(t, unlinkCommands, srv.Commands("UNLINK"))
}

// RunWrongType checks that a command on a key that holds a string, where it needs a hash, fails with
// [segmentadmin.ErrWrongType] (and [segmentadmin.ErrStore]), writes nothing, and leaves the value as it was.
func RunWrongType(t *testing.T, newStore func(t *testing.T, addr string) segmentadmin.Store) {
	t.Helper()

	srv := StartStub(t, false)
	store := newStore(t, srv.Addr())
	t.Cleanup(store.Close)

	const (
		key    = liveKey + ":wrong-type"
		target = liveKey + ":wrong-type-target"
	)

	require.NoError(t, store.SetValue(t.Context(), key, "a string"))

	_, _, err := store.Fields(t.Context(), key)
	require.ErrorIs(t, err, segmentadmin.ErrWrongType)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, err = store.WriteMeta(
		t.Context(),
		key,
		&segmentadmin.MetaWrite{UpdatedAt: metaStamp, Layout: layoutSet, Mode: modeLookup},
	)
	require.ErrorIs(t, err, segmentadmin.ErrWrongType)

	_, err = store.SetPending(t.Context(), key, "id")
	require.ErrorIs(t, err, segmentadmin.ErrWrongType)

	_, err = store.SetValueAtVersion(t.Context(), key, target, "x", 1)
	require.ErrorIs(t, err, segmentadmin.ErrWrongType)

	value, found, err := store.Value(t.Context(), key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "a string", value)

	_, found, err = store.Value(t.Context(), target)
	require.NoError(t, err)
	require.False(t, found, "nothing was written")
}

// RunServerDown checks that every command of a store, called with a canceled context, fails with
// [segmentadmin.ErrStore], while the store works with a live one.
func RunServerDown(t *testing.T, newStore func(t *testing.T, addr string) segmentadmin.Store) {
	t.Helper()

	srv := StartStub(t, false)
	store := newStore(t, srv.Addr())
	t.Cleanup(store.Close)
	require.NoError(t, store.Ping(t.Context()))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, store.Ping(ctx), segmentadmin.ErrStore)

	_, err := store.SAdd(ctx, liveKey, []string{"a"}, time.Hour)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, _, stageErr := store.StageAdd(ctx, lockKey, tmpKey, runToken, []string{"a"}, time.Hour, true)
	require.ErrorIs(t, stageErr, segmentadmin.ErrStore)

	_, _, commitErr := store.Commit(ctx, tokenCommit(1, runToken, false))
	require.ErrorIs(t, commitErr, segmentadmin.ErrStore)

	_, locked := store.Lock(ctx, lockKey, runToken, time.Hour)
	require.ErrorIs(t, locked, segmentadmin.ErrStore)
	require.ErrorIs(t, store.Unlock(ctx, lockKey, lastKey, committedKey, runToken), segmentadmin.ErrStore)

	_, _, err = store.CountKeys(ctx, memberPrefix, countLimit)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	runDownMore(ctx, t, store)
}

// runDownMore is the rest of the commands of RunServerDown.
func runDownMore(ctx context.Context, t *testing.T, store segmentadmin.Store) {
	t.Helper()

	_, err := store.SetValueAtVersion(ctx, pendingHash, lockKey, "x", 1)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, err = store.SetPending(ctx, pendingHash, "x")
	require.ErrorIs(t, err, segmentadmin.ErrStore)
	require.ErrorIs(t, store.ClearPending(ctx, pendingHash, "x"), segmentadmin.ErrStore)

	_, err = store.SRem(ctx, liveKey, []string{"a"})
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, err = store.SetKeys(ctx, []string{memberPrefix + "a"})
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, err = store.SCard(ctx, liveKey)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, _, err = store.KeyTTL(ctx, liveKey)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, _, err = store.Value(ctx, versionKey)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	require.ErrorIs(t, store.SetValue(ctx, versionKey, "v"), segmentadmin.ErrStore)

	_, _, err = store.Unlink(ctx, liveKey)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, err = store.Claim(ctx, lockKey, lastKey, "stale", tmpKey, runToken)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, err = store.Claim(ctx, lockKey, lastKey, "", tmpKey, runToken)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, _, err = store.EditSet(ctx, lockKey, liveKey, []string{"a"}, true)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	nothing := func([]string) error { return nil }

	require.ErrorIs(t, store.EachMember(ctx, liveKey, nothing), segmentadmin.ErrStore)
	require.ErrorIs(t, store.EachKey(ctx, memberPrefix, nothing), segmentadmin.ErrStore)

	_, _, err = store.Fields(ctx, liveKey)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	apply := &segmentadmin.Apply{Lock: lockKey, Token: runToken, Key: liveKey, Batches: [][]string{{"a"}}}

	_, _, err = store.ApplySet(ctx, apply)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	_, err = store.WriteMeta(ctx, liveKey+":meta", &segmentadmin.MetaWrite{})
	require.ErrorIs(t, err, segmentadmin.ErrStore)
}
