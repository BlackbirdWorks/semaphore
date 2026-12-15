package segmentstest

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	lockTTL       = time.Minute
	lockerA       = "token-a"
	lockerB       = "token-b"
	manyIDs       = 2500
	countCap      = 3
	pageSize      = 500
	listed        = 10
	batchOf       = 2
	metaAdd       = 3
	metaFirst     = 4
	allFive       = 5
	replaceWrites = 3
	modeLookup    = "lookup"
	modeSnapshot  = "snapshot"
	secondVersion = 2
	counted       = 42
)

// ExpireFunc ends the life of the lock of a segment in the store under test, as its ttl does when it has passed: the
// contract cannot wait for a ttl. A store that runs on a server deletes the lock key.
type ExpireFunc func(ctx context.Context, t *testing.T, ref *store.Ref)

// harness is a store under test and the way to expire its locks.
type harness struct {
	store.Store

	expire        ExpireFunc
	replaceWrites int
	noStaging     bool
}

// metaKeyOf is the metadata key of the segment of a reference, as the writer makes it.
func metaKeyOf(ref *store.Ref) string { return redisproto.MetaKey("contract:", ref.Name) }

// ContractOption changes what [RunContract] expects of a store.
type ContractOption func(*contractConfig)

type contractConfig struct {
	replaceWrites int
	noStaging     bool
}

// WithoutStaging says that the store has no staging set: [store.Store.Stage] must answer [store.ErrNoStaging].
func WithoutStaging() ContractOption { return func(c *contractConfig) { c.noStaging = true } }

// WithReplaceWrites sets the commands that a replacement of three members in batches of two reports (default 3: two
// staged batches and the swap). A store that swaps in one request reports 1.
func WithReplaceWrites(writes int) ContractOption {
	return func(c *contractConfig) { c.replaceWrites = writes }
}

// errStop ends a scan in the contract.
var errStop = errors.New("stop")

// contractCase is one behaviour that every store has, for both layouts.
type contractCase struct {
	run  func(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref)
	name string
}

// refOf names a segment of its own for a test, so that cases share one server: the key is made of the name of the test.
func refOf(t *testing.T, layout store.Layout) *store.Ref {
	t.Helper()

	sum := fnv.New64a()
	_, err := sum.Write([]byte(t.Name()))
	require.NoError(t, err)

	name := fmt.Sprintf("contract-%x", sum.Sum64())
	ref := &store.Ref{Name: name, Layout: layout, Key: "contract:{" + name + "}"}

	if layout == store.LayoutKeys {
		ref.Key = "contract:" + name + ":"
	}

	return ref
}

func ids(count int) []string {
	out := make([]string, count)
	for i := range count {
		out[i] = "id-" + strconv.Itoa(i)
	}

	return out
}

func scanned(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) []string {
	t.Helper()

	seen := map[string]struct{}{}

	err := backend.Scan(ctx, ref, func(page []string) error {
		for _, id := range page {
			seen[id] = struct{}{}
		}

		return nil
	})
	require.NoError(t, err)

	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}

	slices.Sort(out)

	return out
}

// leaseOf is the lease of a token on a segment, for the mutating calls.
func leaseOf(ref *store.Ref, token string) *store.Lease {
	return &store.Lease{Ref: ref, Token: token, TTL: lockTTL}
}

func lock(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	held, err := backend.Lock(ctx, ref, lockerA, lockTTL)
	require.NoError(t, err)
	require.True(t, held)
}

func add(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref, members ...string) {
	t.Helper()

	lock(ctx, t, backend, ref)

	changed, held, err := backend.Apply(ctx, ref, &store.Change{
		Token: lockerA, Batches: [][]string{members}, TTL: lockTTL,
	})
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, int64(len(members)), changed)
}

func cases() []contractCase {
	return []contractCase{
		{name: "the lock is idempotent by its token and released by its holder only", run: caseLock},
		{name: "renew extends only a live lock of its token", run: caseRenew},
		{name: "apply changes members only while the lock holds the token", run: caseApply},
		{name: "scan gives every member by cursor", run: caseScan},
		{name: "contains answers each id in order", run: caseContains},
		{name: "replace swaps the whole list", run: caseReplace},
		{name: "replace without a member is refused unless allowed", run: caseReplaceEmpty},
		{name: "replace needs a live lock of its token and never takes one", run: caseReplaceLock},
		{name: "an expired lock stops the writes and is free to take", run: caseExpiry},
		{name: "a segment that does not exist is empty", run: caseMissing},
		{name: "a prefix with pattern characters matches only itself", run: caseGlob},
		{name: "count counts and stops at its limit", run: caseCount},
		{name: "reserved keys are not members", run: caseReserved},
		{name: "a staging set takes ids under the lock of its token and is removed on request", run: caseStaging},
	}
}

func caseLock(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	first, err := backend.Lock(ctx, ref, lockerA, lockTTL)
	require.NoError(t, err)

	again, err := backend.Lock(ctx, ref, lockerA, lockTTL)
	require.NoError(t, err)

	other, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)

	assert.Equal(t, [3]bool{true, true, false}, [3]bool{first, again, other})

	require.NoError(t, backend.Unlock(ctx, ref, lockerB)) // not the holder: nothing happens

	stillOther, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.False(t, stillOther)

	require.NoError(t, backend.Unlock(ctx, ref, lockerA))

	freed, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.True(t, freed)
	require.NoError(t, backend.Unlock(ctx, ref, lockerB))
}

// caseRenew: the renewal is strict. The owner renews a live lock; a wrong token, an expired lock (even when nobody took
// it) and a lock that another writer took and released are refused with ErrLockNotHeld and change nothing.
func caseRenew(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	require.ErrorIs(t, backend.Renew(ctx, ref, lockerA, lockTTL), store.ErrLockNotHeld, "no lock is held")

	lock(ctx, t, backend, ref)

	require.NoError(t, backend.Renew(ctx, ref, lockerA, lockTTL))
	require.NoError(t, backend.Renew(ctx, ref, lockerA, lockTTL), "again and again")
	require.ErrorIs(t, backend.Renew(ctx, ref, lockerB, lockTTL), store.ErrLockNotHeld, "a wrong token")

	still, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.False(t, still, "the refused renewal did not give the lock away")

	backend.expire(ctx, t, ref)

	require.ErrorIs(t, backend.Renew(ctx, ref, lockerA, lockTTL), store.ErrLockNotHeld, "expired, nobody came")

	free, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.True(t, free, "the refused renewal did not take the lock")

	require.NoError(t, backend.Unlock(ctx, ref, lockerB))
	require.ErrorIs(t, backend.Renew(ctx, ref, lockerA, lockTTL), store.ErrLockNotHeld, "taken and released by another")

	taken, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.True(t, taken, "the lock is still free: nothing was taken by the refused renewal")
	require.NoError(t, backend.Unlock(ctx, ref, lockerB))
}

func caseApply(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	lock(ctx, t, backend, ref)

	change := &store.Change{Token: lockerA, Batches: [][]string{{"a", "b"}, {"b", "c"}}, TTL: lockTTL}

	added, held, err := backend.Apply(ctx, ref, change)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(metaAdd), true}, [2]any{added, held})

	change.Batches, change.Remove = [][]string{{"a", "zz"}}, true

	removed, held, err := backend.Apply(ctx, ref, change)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(1), true}, [2]any{removed, held})
	assert.Equal(t, []string{"b", "c"}, scanned(ctx, t, backend, ref))

	change.Token, change.Batches, change.Remove = lockerB, [][]string{{"x"}}, false

	foreign, ok, applyErr := backend.Apply(ctx, ref, change) // both layouts check the token
	require.NoError(t, applyErr)
	assert.Equal(t, [2]any{int64(0), false}, [2]any{foreign, ok})
	assert.Equal(t, []string{"b", "c"}, scanned(ctx, t, backend, ref))

	change.Remove = true
	change.Batches = [][]string{{"b"}}

	foreign, ok, applyErr = backend.Apply(ctx, ref, change)
	require.NoError(t, applyErr)
	assert.Equal(t, [2]any{int64(0), false}, [2]any{foreign, ok})
	assert.Equal(t, []string{"b", "c"}, scanned(ctx, t, backend, ref))

	require.NoError(t, backend.Unlock(ctx, ref, lockerA))
}

func caseScan(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	want := ids(manyIDs)

	lock(ctx, t, backend, ref)

	for batch := range slices.Chunk(want, pageSize) {
		_, held, err := backend.Apply(ctx, ref, &store.Change{
			Token: lockerA, Batches: [][]string{batch}, TTL: lockTTL,
		})
		require.NoError(t, err)
		require.True(t, held)
	}

	slices.Sort(want)
	assert.Equal(t, want, scanned(ctx, t, backend, ref))

	stop := errStop
	pages := 0

	err := backend.Scan(ctx, ref, func([]string) error {
		pages++

		return stop
	})
	require.ErrorIs(t, err, stop)
	assert.Equal(t, 1, pages)
}

func caseContains(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	add(ctx, t, backend, ref, "a", "c")

	got, err := backend.Contains(ctx, ref, []string{"c", "b", "a", "c"})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false, true, true}, got)

	many := ids(manyIDs)
	many[manyIDs-1] = "c"

	got, err = backend.Contains(ctx, ref, many)
	require.NoError(t, err)
	assert.Len(t, got, manyIDs)
	assert.True(t, got[manyIDs-1])
	assert.False(t, got[0])
}

func replacement(token string, allowEmpty bool, members ...string) *store.Replacement {
	return &store.Replacement{
		IDs: slices.Values(members), Token: token, BatchSize: batchOf, TTL: lockTTL,
		AllowEmpty: allowEmpty,
	}
}

// stagingLimit is the limit that the staging cases give to Count: above the members they stage.
const stagingLimit = 100

func caseStaging(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	lock(ctx, t, backend, ref)

	if backend.noStaging {
		err := backend.Stage(ctx, leaseOf(ref, lockerA), []string{"a"}, time.Minute)
		require.ErrorIs(t, err, store.ErrNoStaging)

		_, err = backend.Staging(ref, lockerA)
		require.ErrorIs(t, err, store.ErrNoStaging)

		return
	}

	staging, err := backend.Staging(ref, lockerA)
	require.NoError(t, err)

	add(ctx, t, backend, ref, "live")

	staged := []string{"a", "b", "c"}

	require.NoError(t, backend.Stage(ctx, leaseOf(ref, lockerA), []string{"a", "b"}, time.Minute))
	require.NoError(t, backend.Stage(ctx, leaseOf(ref, lockerA), []string{"b", "c"}, time.Minute)) // a set: b once
	require.NoError(t, backend.Stage(ctx, leaseOf(ref, lockerA), nil, time.Minute))

	found, err := backend.Contains(ctx, staging, []string{"a", "b", "c", "live"})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, true, true, false}, found)

	count, _, err := backend.Count(ctx, staging, stagingLimit)
	require.NoError(t, err)
	assert.Equal(t, int64(len(staged)), count)
	assert.Equal(t, []string{"live"}, scanned(ctx, t, backend, ref), "the segment is untouched")

	err = backend.Stage(ctx, leaseOf(ref, lockerB), []string{"z"}, time.Minute)
	require.ErrorIs(t, err, store.ErrLockNotHeld, "another token is refused")

	require.NoError(t, backend.Unstage(ctx, ref, lockerA))
	require.NoError(t, backend.Unstage(ctx, ref, lockerA), "again is no error")

	count, _, err = backend.Count(ctx, staging, stagingLimit)
	require.NoError(t, err)
	assert.Zero(t, count)
}

func caseReplace(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	add(ctx, t, backend, ref, "a", "b", "c")

	if ref.Layout == store.LayoutKeys {
		_, err := backend.Replace(ctx, ref, replacement(lockerA, false, "c", "d", "e"))
		require.Error(t, err) // member keys have no atomic swap
		assert.Equal(t, []string{"a", "b", "c"}, scanned(ctx, t, backend, ref))

		return
	}

	writes, err := backend.Replace(ctx, ref, replacement(lockerA, false, "c", "d", "e"))
	require.NoError(t, err)
	assert.Equal(t, int64(backend.replaceWrites), writes) // two staged batches of two, and the swap
	assert.Equal(t, []string{"c", "d", "e"}, scanned(ctx, t, backend, ref))

	// the swap leaves the lock with its token: the writer records the change under it and releases it itself
	other, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.False(t, other)

	require.NoError(t, backend.Unlock(ctx, ref, lockerA))

	freed, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.True(t, freed)
}

func caseReplaceLock(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	if ref.Layout == store.LayoutKeys {
		t.Skip("the keys layout has no swap")
	}

	add(ctx, t, backend, ref, "a", "b")

	_, err := backend.Replace(ctx, ref, replacement(lockerB, false, "x")) // another writer's token
	require.ErrorIs(t, err, store.ErrLockNotHeld)
	assert.Equal(t, []string{"a", "b"}, scanned(ctx, t, backend, ref))

	// the swap never takes a lock: not one that ended with nobody there ...
	backend.expire(ctx, t, ref)

	_, err = backend.Replace(ctx, ref, replacement(lockerA, false, "x"))
	require.ErrorIs(t, err, store.ErrLockNotHeld, "the lock ended and nobody took it")
	assert.Equal(t, []string{"a", "b"}, scanned(ctx, t, backend, ref))

	// ... nor one that another writer took and released after it ended
	other, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	require.True(t, other)

	_, err = backend.Replace(ctx, ref, replacement(lockerA, false, "x"))
	require.ErrorIs(t, err, store.ErrLockNotHeld, "another writer holds the lock")
	assert.Equal(t, []string{"a", "b"}, scanned(ctx, t, backend, ref))

	require.NoError(t, backend.Unlock(ctx, ref, lockerB))

	_, err = backend.Replace(ctx, ref, replacement(lockerA, false, "x"))
	require.ErrorIs(t, err, store.ErrLockNotHeld, "a free lock is not taken for the token")
	assert.Equal(t, []string{"a", "b"}, scanned(ctx, t, backend, ref))

	lock(ctx, t, backend, ref)

	_, err = backend.Replace(ctx, ref, replacement(lockerA, false, "x")) // the holder swaps
	require.NoError(t, err)
	assert.Equal(t, []string{"x"}, scanned(ctx, t, backend, ref))
}

func caseReplaceEmpty(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	if ref.Layout == store.LayoutKeys {
		t.Skip("the keys layout has no swap")
	}

	add(ctx, t, backend, ref, "a")

	_, err := backend.Replace(ctx, ref, replacement(lockerA, false))
	require.Error(t, err)
	assert.Equal(t, []string{"a"}, scanned(ctx, t, backend, ref))

	lock(ctx, t, backend, ref) // the refused swap released the lock: a swap never takes one

	_, err = backend.Replace(ctx, ref, replacement(lockerA, true))
	require.NoError(t, err)
	assert.Empty(t, scanned(ctx, t, backend, ref))
}

func caseExpiry(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	add(ctx, t, backend, ref, "a")

	backend.expire(ctx, t, ref)

	changed, held, err := backend.Apply(ctx, ref, &store.Change{
		Token: lockerA, Batches: [][]string{{"b"}}, TTL: lockTTL,
	})
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(0), false}, [2]any{changed, held}) // nothing is written once the lock has expired
	assert.Equal(t, []string{"a"}, scanned(ctx, t, backend, ref))

	free, err := backend.Lock(ctx, ref, lockerB, lockTTL) // and another writer can take it
	require.NoError(t, err)
	assert.True(t, free)

	changed, held, err = backend.Apply(ctx, ref, &store.Change{
		Token: lockerA, Batches: [][]string{{"c"}}, TTL: lockTTL,
	})
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(0), false}, [2]any{changed, held}) // the old holder stays out
	assert.Equal(t, []string{"a"}, scanned(ctx, t, backend, ref))
}

func caseMissing(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	pages := 0

	require.NoError(t, backend.Scan(ctx, ref, func(ids []string) error {
		pages += len(ids)

		return nil
	}))
	assert.Zero(t, pages)

	none, err := backend.Contains(ctx, ref, nil)
	require.NoError(t, err)
	assert.Equal(t, []bool{}, none)

	absent, err := backend.Contains(ctx, ref, []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, []bool{false, false}, absent)

	_, ok, err := backend.Meta(ctx, metaKeyOf(ref))
	require.NoError(t, err)
	assert.False(t, ok)
}

// caseGlob keeps a prefix with the characters of a SCAN pattern from matching a neighbour.
func caseGlob(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	odd := *ref
	odd.Name += "-odd"
	odd.Key = ref.Key + `a*b?c[d]e\f:`

	decoy := *ref
	decoy.Name += "-decoy"
	decoy.Key = ref.Key + "aXXbYcdef:" // matches the odd prefix when it is read as a pattern

	add(ctx, t, backend, &decoy, "decoy")
	require.NoError(t, backend.Unlock(ctx, &decoy, lockerA))

	add(ctx, t, backend, &odd, "mine")

	assert.Equal(t, []string{"mine"}, scanned(ctx, t, backend, &odd))

	got, err := backend.Contains(ctx, &odd, []string{"mine", "decoy"})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false}, got)

	count, more, err := backend.Count(ctx, &odd, listed)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(1), false}, [2]any{count, more})
}

func caseCount(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	none, more, err := backend.Count(ctx, ref, countCap)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(0), false}, [2]any{none, more})

	add(ctx, t, backend, ref, "a", "b")

	two, more, err := backend.Count(ctx, ref, listed)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(batchOf), false}, [2]any{two, more})

	if ref.Layout == store.LayoutKeys {
		lock(ctx, t, backend, ref)

		_, _, err = backend.Apply(
			ctx,
			ref,
			&store.Change{Token: lockerA, Batches: [][]string{{"c", "d", "e"}}, TTL: lockTTL},
		)
		require.NoError(t, err)

		// a store may stop at the limit or count on: when it stops it says so and has counted at least the limit
		capped, over, countErr := backend.Count(ctx, ref, countCap)
		require.NoError(t, countErr)

		if over {
			assert.GreaterOrEqual(t, capped, int64(countCap))
		} else {
			assert.Equal(t, int64(allFive), capped)
		}
	}
}

func caseReserved(ctx context.Context, t *testing.T, backend *harness, ref *store.Ref) {
	t.Helper()

	reserved := ref.Key + "version"
	withReserved := *ref
	metaKey := metaKeyOf(ref)
	withReserved.Reserved = []string{reserved, metaKey}

	add(ctx, t, backend, &withReserved, "a")
	require.NoError(t, backend.Announce(ctx, leaseOf(ref, lockerA), reserved, "v1"))

	_, err := backend.WriteMeta(ctx, leaseOf(ref, lockerA), metaKey, &store.MetaWrite{
		UpdatedAt: time.Unix(1, 0).UTC(), Layout: ref.Layout, Mode: modeLookup, Members: 1, HasMembers: true,
	})
	require.NoError(t, err)

	// the control keys under the member prefix (version key, metadata hash) are no members for a count either
	count, more, err := backend.Count(ctx, &withReserved, listed)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(1), false}, [2]any{count, more})

	assert.Equal(t, []string{"a"}, scanned(ctx, t, backend, &withReserved))

	got, err := backend.Contains(ctx, &withReserved, []string{"a", "version"})
	require.NoError(t, err)

	if ref.Layout == store.LayoutKeys { // a reserved key is not a member
		assert.Equal(t, []bool{true, false}, got)
	}

	value, ok, err := backend.Value(ctx, reserved)
	require.NoError(t, err)
	assert.Equal(t, [2]any{"v1", true}, [2]any{value, ok})

	_, ok, err = backend.Value(ctx, reserved+"-none")
	require.NoError(t, err)
	assert.False(t, ok)
}

// RunContract runs the contract of a [store.Store] against the stores that newStore makes, for both layouts, as
// parallel subtests. Several cases may share one server: each one has keys of its own. newStore returns the store and
// the [ExpireFunc] of its server; the store is closed by the caller of newStore (a test cleanup).
func RunContract(t *testing.T, newStore func(t *testing.T) (store.Store, ExpireFunc), opts ...ContractOption) {
	t.Helper()

	cfg := contractConfig{replaceWrites: replaceWrites}

	for _, opt := range opts {
		opt(&cfg)
	}

	for _, layout := range []store.Layout{store.LayoutSet, store.LayoutKeys} {
		for _, tt := range cases() {
			t.Run(string(layout)+" "+tt.name, func(t *testing.T) {
				t.Parallel()

				backend, expire := newStore(t)

				tt.run(
					t.Context(),
					t,
					&harness{
						Store: backend, expire: expire, replaceWrites: cfg.replaceWrites, noStaging: cfg.noStaging,
					},
					refOf(t, layout),
				)
			})
		}
	}

	runGuardTable(t, newStore)

	t.Run("the metadata counts its version and keeps the members", func(t *testing.T) {
		t.Parallel()

		backend, _ := newStore(t)

		ref := refOf(t, store.LayoutSet)

		runMeta(t.Context(), t, backend, ref)
		runMetaCount(t.Context(), t, backend, ref)
	})

	t.Run("a write that lost the lock raises the version and nothing else", func(t *testing.T) {
		t.Parallel()

		backend, _ := newStore(t)

		runVersionOnly(t.Context(), t, backend, refOf(t, store.LayoutSet))
	})

	for _, tt := range []struct {
		name    string
		pending string
	}{
		{name: "a missing record", pending: ""},
		{name: "a record that holds only a pending mark", pending: "other-change"},
	} {
		t.Run("a write that lost the lock leaves a readable record on "+tt.name, func(t *testing.T) {
			t.Parallel()

			backend, _ := newStore(t)

			runVersionOnlyFresh(t.Context(), t, backend, refOf(t, store.LayoutSet), tt.pending)
		})
	}

	t.Run("the epoch of a record is set once, by the first write that has one", func(t *testing.T) {
		t.Parallel()

		backend, _ := newStore(t)

		runEpoch(t.Context(), t, backend, refOf(t, store.LayoutSet))
	})

	t.Run("writers that create a record at once end with one epoch", func(t *testing.T) {
		t.Parallel()

		backend, _ := newStore(t)

		runEpochRace(t.Context(), t, backend, refOf(t, store.LayoutSet))
	})

	t.Run("the pending mark is kept until the write that saw it ends it", func(t *testing.T) {
		t.Parallel()

		backend, _ := newStore(t)

		runPending(t.Context(), t, backend, refOf(t, store.LayoutSet))
	})
}

// runVersionOnly: a write with VersionOnly (the writer lost the lock) raises the version and sets the time; the layout,
// the mode, the count, the pending mark of the holder and its lock stay as they were.
func runVersionOnly(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	key := metaKeyOf(ref)
	first := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)
	second := first.Add(time.Hour)

	lock(ctx, t, backend, ref)

	_, err := backend.WriteMeta(ctx, leaseOf(ref, lockerA), key, &store.MetaWrite{
		UpdatedAt: first, Layout: store.LayoutSet, Mode: modeSnapshot, Members: counted, HasMembers: true,
	})
	require.NoError(t, err)

	_, err = backend.SetPending(ctx, leaseOf(ref, lockerA), key, "holder-change")
	require.NoError(t, err)

	before, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	require.True(t, found)

	version, err := backend.WriteMeta(ctx, leaseOf(ref, lockerA), key, &store.MetaWrite{
		UpdatedAt: second, Layout: store.LayoutKeys, Mode: modeLookup, VersionOnly: true,
		ClearPending: "an-older-change", // not the holder's mark: it stays
	})
	require.NoError(t, err)
	assert.Equal(t, before.Version+1, version)

	after, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	require.True(t, found)

	want := before
	want.Version = before.Version + 1
	want.UpdatedAt = second

	assert.Equal(t, want, after, "only the version and the time moved")

	stillMine, err := backend.Lock(ctx, ref, lockerA, lockTTL)
	require.NoError(t, err)

	other, err := backend.Lock(ctx, ref, lockerB, lockTTL)
	require.NoError(t, err)
	assert.Equal(t, [2]bool{true, false}, [2]bool{stillMine, other}, "the lock stays with its holder")
}

// runVersionOnlyFresh: a write that lost the lock before any record existed (or when only a pending mark did) still
// leaves a record that every reader decodes: the layout and mode of the writer are set where there are none, the
// version counts, the mark of another change stays, and a normal write that follows counts on.
func runVersionOnlyFresh(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref, pending string) {
	t.Helper()

	key := metaKeyOf(ref)
	first := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)

	lock(ctx, t, backend, ref)

	if pending != "" {
		_, err := backend.SetPending(ctx, leaseOf(ref, lockerA), key, pending)
		require.NoError(t, err)
	}

	version, err := backend.WriteMeta(ctx, leaseOf(ref, lockerA), key, &store.MetaWrite{
		UpdatedAt: first, Layout: ref.Layout, Mode: modeLookup, VersionOnly: true,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), version)

	got, found, err := backend.Meta(ctx, key)
	require.NoError(t, err, "the record decodes")
	require.True(t, found)

	want := store.Meta{Version: 1, UpdatedAt: first, Layout: ref.Layout, Mode: modeLookup, Pending: pending}
	assert.Equal(t, want, got)

	version, err = backend.WriteMeta(ctx, leaseOf(ref, lockerA), key, &store.MetaWrite{
		UpdatedAt: first.Add(time.Hour), Layout: store.LayoutKeys, Mode: modeSnapshot, Members: counted,
		HasMembers: true,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(secondVersion), version)

	got, _, err = backend.Meta(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, store.Meta{
		Version: secondVersion, UpdatedAt: first.Add(time.Hour), Layout: store.LayoutKeys, Mode: modeSnapshot,
		Members: counted, HasMembers: true, Pending: pending,
	}, got, "a normal write sets everything")
}

func runPending(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	key := metaKeyOf(ref)
	lease := leaseOf(ref, lockerA)

	lock(ctx, t, backend, ref)

	pendingOf := func() (string, bool) {
		meta, found, err := backend.Meta(ctx, key)
		require.NoError(t, err)

		return meta.Pending, found
	}

	previous, err := backend.SetPending(ctx, lease, key, "one")
	require.NoError(t, err)
	assert.Empty(t, previous, "no mark was there")

	got, found := pendingOf()
	assert.Equal(t, "one", got)
	assert.False(t, found) // a mark alone is no record of a change

	require.NoError(t, backend.ClearPending(ctx, lease, key, "other"))

	got, _ = pendingOf()
	assert.Equal(t, "one", got)

	previous, err = backend.SetPending(ctx, lease, key, "two") // a newer change replaces the mark
	require.NoError(t, err)
	assert.Equal(t, "one", previous, "the call returns the mark that it replaced, read in the step that writes")

	write := &store.MetaWrite{
		UpdatedAt: time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC), Layout: store.LayoutSet, Mode: modeLookup,
		ClearPending: "one", // the write saw the older mark: the newer one stays
	}

	version, err := backend.WriteMeta(ctx, lease, key, write)
	require.NoError(t, err)
	assert.Equal(t, int64(1), version)

	got, found = pendingOf()
	assert.Equal(t, "two", got)
	assert.True(t, found)

	write.ClearPending = "two"

	_, err = backend.WriteMeta(ctx, lease, key, write)
	require.NoError(t, err)

	got, _ = pendingOf()
	assert.Empty(t, got)

	previous, err = backend.SetPending(ctx, lease, key, "three")
	require.NoError(t, err)
	assert.Empty(t, previous, "the mark was cleared")
	require.NoError(t, backend.ClearPending(ctx, lease, key, "three"))

	got, _ = pendingOf()
	assert.Empty(t, got)
}

func runMeta(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	key := metaKeyOf(ref)
	lease := leaseOf(ref, lockerA)

	lock(ctx, t, backend, ref)

	_, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	assert.False(t, found)

	stamp := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)
	write := &store.MetaWrite{
		UpdatedAt:  stamp,
		Layout:     store.LayoutSet,
		Mode:       modeLookup,
		Members:    metaFirst,
		HasMembers: true,
	}

	one, err := backend.WriteMeta(ctx, lease, key, write)
	require.NoError(t, err)

	write.Members = metaAdd

	two, err := backend.WriteMeta(ctx, lease, key, write)
	require.NoError(t, err)

	assert.Equal(t, []int64{1, 2}, []int64{one, two})

	meta, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	require.True(t, found)

	assert.Equal(t, store.Meta{
		UpdatedAt:  stamp,
		Layout:     store.LayoutSet,
		Mode:       modeLookup,
		Version:    secondVersion,
		Members:    metaAdd,
		HasMembers: true,
	}, meta)

	write.HasMembers = false // a change that could not count forgets the old count

	three, err := backend.WriteMeta(ctx, lease, key, write)
	require.NoError(t, err)

	meta, _, err = backend.Meta(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, store.Meta{
		UpdatedAt: stamp, Layout: store.LayoutSet, Mode: modeLookup, Version: three, HasMembers: false,
	}, meta)
}

// runMetaCount pins that a record written with a set to count holds the count of the set at the write, whatever count
// the caller knew.
func runMetaCount(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	key := metaKeyOf(ref)

	add(ctx, t, backend, ref, "a", "b", "c")

	_, err := backend.WriteMeta(ctx, leaseOf(ref, lockerA), key, &store.MetaWrite{
		UpdatedAt: time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC), Layout: store.LayoutSet, Mode: modeLookup,
		CountSet: ref, Members: metaFirst, HasMembers: false,
	})
	require.NoError(t, err)

	meta, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, [3]any{true, true, int64(metaAdd)}, [3]any{found, meta.HasMembers, meta.Members})
}

// runEpoch: a record written without an epoch (the form of a record that an older writer made) has none; the first
// write that carries one sets it, and no later write changes it, whatever it carries, even a write that lost the lock.
func runEpoch(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	key := metaKeyOf(ref)
	stamp := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)

	lock(ctx, t, backend, ref)

	const (
		epochA = "epoch-a"
		epochB = "epoch-b"
		epochC = "epoch-c"
	)

	steps := []struct {
		name        string
		epoch       string
		wantEpoch   string
		versionOnly bool
	}{
		{name: "an old writer"},
		{name: "the first write with an epoch", epoch: epochA, wantEpoch: epochA},
		{name: "another epoch", epoch: epochB, wantEpoch: epochA},
		{name: "a write that lost the lock", epoch: epochC, versionOnly: true, wantEpoch: epochA},
		{name: "a write with none", wantEpoch: epochA},
	}

	for i := range steps {
		step := &steps[i]

		version, err := backend.WriteMeta(ctx, leaseOf(ref, lockerA), key, &store.MetaWrite{
			UpdatedAt: stamp, Layout: ref.Layout, Mode: modeLookup, Epoch: step.epoch, VersionOnly: step.versionOnly,
		})
		require.NoError(t, err, step.name)
		assert.Equal(t, int64(i+1), version, step.name)

		got, found, err := backend.Meta(ctx, key)
		require.NoError(t, err, step.name)
		require.True(t, found, step.name)
		assert.Equal(t, step.wantEpoch, got.Epoch, step.name)
	}
}

// runEpochRace: writers that create the record at the same time, each with an epoch of its own, end with the epoch of
// one of them, and it is the same for every reader afterwards.
func runEpochRace(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	const writers = 8

	key := metaKeyOf(ref)
	stamp := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)

	lock(ctx, t, backend, ref)

	var (
		group sync.WaitGroup
		errs  [writers]error
		wants [writers]string
	)

	for i := range writers {
		wants[i] = fmt.Sprintf("epoch-%d", i)

		group.Go(func() {
			_, errs[i] = backend.WriteMeta(ctx, leaseOf(ref, lockerA), key, &store.MetaWrite{
				UpdatedAt: stamp, Layout: ref.Layout, Mode: modeLookup, Epoch: wants[i],
			})
		})
	}

	group.Wait()

	for i := range writers {
		require.NoError(t, errs[i])
	}

	first, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	require.True(t, found)
	assert.Contains(t, wants, first.Epoch, "the epoch is one that a writer carried")
	assert.Equal(t, int64(writers), first.Version)

	second, _, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, first.Epoch, second.Epoch, "every reader sees the same one")
}
