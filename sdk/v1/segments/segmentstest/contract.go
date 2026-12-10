package segmentstest

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	lockTTL   = time.Minute
	tokenA    = "token-a"
	tokenB    = "token-b"
	manyIDs   = 2500
	countCap  = 3
	pageSize  = 500
	listed    = 10
	batchOf   = 2
	metaAdd   = 3
	metaDrop  = -9
	metaFirst = 4
	metaStamp = "2026-12-09T10:00:00Z"
)

// errStop ends a scan in the contract.
var errStop = errors.New("stop")

// contractCase is one behaviour that every store has, for both layouts.
type contractCase struct {
	run  func(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref)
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

func lock(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	held, err := backend.Lock(ctx, ref, tokenA, lockTTL)
	require.NoError(t, err)
	require.True(t, held)
}

func add(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref, members ...string) {
	t.Helper()

	lock(ctx, t, backend, ref)

	changed, held, err := backend.Apply(ctx, ref, &store.Change{
		Token: tokenA, Batches: [][]string{members}, TTL: lockTTL,
	})
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, int64(len(members)), changed)
}

func cases() []contractCase {
	return []contractCase{
		{name: "the lock is idempotent by its token and released by its holder only", run: caseLock},
		{name: "apply changes members only while the lock holds the token", run: caseApply},
		{name: "scan gives every member by cursor", run: caseScan},
		{name: "contains answers each id in order", run: caseContains},
		{name: "replace swaps the whole list", run: caseReplace},
		{name: "replace without a member is refused unless allowed", run: caseReplaceEmpty},
		{name: "count counts and stops at its limit", run: caseCount},
		{name: "reserved keys are not members", run: caseReserved},
	}
}

func caseLock(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	first, err := backend.Lock(ctx, ref, tokenA, lockTTL)
	require.NoError(t, err)

	again, err := backend.Lock(ctx, ref, tokenA, lockTTL)
	require.NoError(t, err)

	other, err := backend.Lock(ctx, ref, tokenB, lockTTL)
	require.NoError(t, err)

	assert.Equal(t, [3]bool{true, true, false}, [3]bool{first, again, other})

	require.NoError(t, backend.Unlock(ctx, ref, tokenB)) // not the holder: nothing happens

	stillOther, err := backend.Lock(ctx, ref, tokenB, lockTTL)
	require.NoError(t, err)
	assert.False(t, stillOther)

	require.NoError(t, backend.Unlock(ctx, ref, tokenA))

	freed, err := backend.Lock(ctx, ref, tokenB, lockTTL)
	require.NoError(t, err)
	assert.True(t, freed)
	require.NoError(t, backend.Unlock(ctx, ref, tokenB))
}

func caseApply(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	lock(ctx, t, backend, ref)

	change := &store.Change{Token: tokenA, Batches: [][]string{{"a", "b"}, {"b", "c"}}, TTL: lockTTL}

	added, held, err := backend.Apply(ctx, ref, change)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(metaAdd), true}, [2]any{added, held})

	change.Batches, change.Remove = [][]string{{"a", "zz"}}, true

	removed, held, err := backend.Apply(ctx, ref, change)
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(1), true}, [2]any{removed, held})
	assert.Equal(t, []string{"b", "c"}, scanned(ctx, t, backend, ref))

	if ref.Layout == store.LayoutSet { // a set is checked against the lock; member keys have none
		change.Token, change.Batches, change.Remove = tokenB, [][]string{{"x"}}, false

		foreign, ok, applyErr := backend.Apply(ctx, ref, change)
		require.NoError(t, applyErr)
		assert.Equal(t, [2]any{int64(0), false}, [2]any{foreign, ok})
		assert.Equal(t, []string{"b", "c"}, scanned(ctx, t, backend, ref))
	}

	require.NoError(t, backend.Unlock(ctx, ref, tokenA))
}

func caseScan(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	want := ids(manyIDs)

	lock(ctx, t, backend, ref)

	for batch := range slices.Chunk(want, pageSize) {
		_, held, err := backend.Apply(ctx, ref, &store.Change{
			Token: tokenA, Batches: [][]string{batch}, TTL: lockTTL,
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

func caseContains(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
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

func caseReplace(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	if ref.Layout == store.LayoutKeys {
		t.Skip("the keys layout has no swap")
	}

	add(ctx, t, backend, ref, "a", "b", "c")

	require.NoError(t, backend.Replace(ctx, ref, replacement(tokenA, false, "c", "d", "e")))
	assert.Equal(t, []string{"c", "d", "e"}, scanned(ctx, t, backend, ref))
}

func caseReplaceEmpty(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	if ref.Layout == store.LayoutKeys {
		t.Skip("the keys layout has no swap")
	}

	add(ctx, t, backend, ref, "a")

	require.Error(t, backend.Replace(ctx, ref, replacement(tokenA, false)))
	assert.Equal(t, []string{"a"}, scanned(ctx, t, backend, ref))

	require.NoError(t, backend.Replace(ctx, ref, replacement(tokenA, true)))
	assert.Empty(t, scanned(ctx, t, backend, ref))
}

func caseCount(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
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
			&store.Change{Token: tokenA, Batches: [][]string{{"c", "d", "e"}}, TTL: lockTTL},
		)
		require.NoError(t, err)

		capped, over, countErr := backend.Count(ctx, ref, countCap)
		require.NoError(t, countErr)
		assert.Equal(t, [2]any{int64(countCap), true}, [2]any{capped, over})
	}
}

func caseReserved(ctx context.Context, t *testing.T, backend store.Store, ref *store.Ref) {
	t.Helper()

	reserved := ref.Key + "version"
	withReserved := *ref
	withReserved.Reserved = []string{reserved}

	add(ctx, t, backend, &withReserved, "a")
	require.NoError(t, backend.Announce(ctx, reserved, "v1"))

	assert.Equal(t, []string{"a"}, scanned(ctx, t, backend, &withReserved))

	value, ok, err := backend.Value(ctx, reserved)
	require.NoError(t, err)
	assert.Equal(t, [2]any{"v1", true}, [2]any{value, ok})

	_, ok, err = backend.Value(ctx, reserved+"-none")
	require.NoError(t, err)
	assert.False(t, ok)
}

// RunContract runs the contract of a [store.Store] against the stores that newStore makes, for both layouts, as
// parallel subtests. Several cases may share one server: each one has keys of its own. The store is closed by the
// caller of newStore (a test cleanup).
func RunContract(t *testing.T, newStore func(t *testing.T) store.Store) {
	t.Helper()

	for _, layout := range []store.Layout{store.LayoutSet, store.LayoutKeys} {
		for _, tt := range cases() {
			t.Run(string(layout)+" "+tt.name, func(t *testing.T) {
				t.Parallel()

				tt.run(t.Context(), t, newStore(t), refOf(t, layout))
			})
		}
	}

	t.Run("the metadata counts its version and keeps the members", func(t *testing.T) {
		t.Parallel()

		runMeta(t.Context(), t, newStore(t), refOf(t, store.LayoutSet).Key+":meta")
	})
}

func runMeta(ctx context.Context, t *testing.T, backend store.Store, key string) {
	t.Helper()

	_, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	assert.False(t, found)

	write := &store.MetaWrite{UpdatedAt: metaStamp, Layout: "set", Mode: "lookup", Members: metaFirst}

	one, err := backend.WriteMeta(ctx, key, write)
	require.NoError(t, err)

	write.Members, write.Relative = metaAdd, true

	two, err := backend.WriteMeta(ctx, key, write)
	require.NoError(t, err)

	write.Members = metaDrop

	three, err := backend.WriteMeta(ctx, key, write)
	require.NoError(t, err)

	assert.Equal(t, []int64{1, 2, 3}, []int64{one, two, three})

	fields, found, err := backend.Meta(ctx, key)
	require.NoError(t, err)
	require.True(t, found)

	assert.Equal(t, []store.Field{
		{Name: "layout", Value: "set"}, {Name: "members", Value: "0"}, {Name: "mode", Value: "lookup"},
		{Name: "updatedAt", Value: metaStamp}, {Name: "version", Value: "3"},
	}, fields)
}
