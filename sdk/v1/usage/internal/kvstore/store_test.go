package kvstore_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var errBoom = errors.New("boom")

// failed passes the error of a call under test on, wrapped, so that a table of calls can return it.
func failed(err error) error {
	if err != nil {
		return fmt.Errorf("call: %w", err)
	}

	return nil
}

// memory is the commands of an adapter on maps: one sorted set, and hashes by key.
type memory struct {
	hashes map[string]map[string]int64
	zset   map[string]int64
	// fail names the commands that fail with errBoom.
	fail map[string]bool
	// onRange runs before every ZRange, with its number.
	onRange func(call int)
	ranges  int
}

func (m *memory) HMGet(_ context.Context, keys, flags []string) ([]map[string]int64, error) {
	out := make([]map[string]int64, len(keys))

	for i, key := range keys {
		out[i] = map[string]int64{}

		for _, flag := range flags {
			if count, ok := m.hashes[key][flag]; ok {
				out[i][flag] = count
			}
		}
	}

	return out, m.check("HMGet")
}

func (m *memory) HScanWindow(_ context.Context, keys []string, visit func(int, map[string]int64)) error {
	for i, key := range keys {
		visit(i, m.hashes[key])
	}

	return m.check("HScanWindow")
}

func (m *memory) ZMScore(_ context.Context, _ string, members []string, visit func(string, int64)) error {
	for _, member := range members {
		if score, ok := m.zset[member]; ok {
			visit(member, score)
		}
	}

	return m.check("ZMScore")
}

func (m *memory) ZScanAll(_ context.Context, _ string, visit func(string, int64)) error {
	for name, score := range m.zset {
		visit(name, score)
	}

	return m.check("ZScanAll")
}

func (m *memory) ZRangeByScore(_ context.Context, _ string, end int64, want int) ([]kvstore.Member, error) {
	var out []kvstore.Member

	for _, member := range m.ordered() {
		if member.Score < end && len(out) < want {
			out = append(out, member)
		}
	}

	return out, m.check("ZRangeByScore")
}

func (m *memory) ZProbe(_ context.Context, _, member string, score int64) (kvstore.Probe, error) {
	var out kvstore.Probe

	if _, held := m.zset[member]; held {
		out.Held, out.Score = true, m.zset[member]
		out.Rank = int64(slices.IndexFunc(m.ordered(), func(e kvstore.Member) bool { return e.Name == member }))
	}

	for _, entry := range m.zset {
		switch {
		case entry < score:
			out.Below++
		case entry == score:
			out.Ties++
		}
	}

	return out, m.check("ZProbe")
}

func (m *memory) ZRange(_ context.Context, _ string, first, last int64) ([]kvstore.Member, error) {
	m.ranges++
	if m.onRange != nil {
		m.onRange(m.ranges)
	}

	all := m.ordered()
	first, last = max(first, 0), min(last, int64(len(all))-1)

	var out []kvstore.Member
	if first <= last {
		out = all[first : last+1]
	}

	return out, m.check("ZRange")
}

func (m *memory) ordered() []kvstore.Member {
	out := make([]kvstore.Member, 0, len(m.zset))
	for name, score := range m.zset {
		out = append(out, kvstore.Member{Name: name, Score: score})
	}

	slices.SortFunc(out, func(x, y kvstore.Member) int {
		return cmp.Or(cmp.Compare(x.Score, y.Score), cmp.Compare(x.Name, y.Name))
	})

	return out
}

func (m *memory) check(name string) error {
	if m.fail[name] {
		return errBoom
	}

	return nil
}

func newStore(t *testing.T, mem *memory) *kvstore.Store {
	t.Helper()

	keys, err := layout.New("")
	require.NoError(t, err)

	return kvstore.New(mem, keys, "test", 0)
}

func TestStore_CountsAndLastUsed(t *testing.T) {
	t.Parallel()

	keys, err := layout.New("")
	require.NoError(t, err)

	moment := time.Date(2099, 6, 15, 9, 0, 0, 0, time.UTC)
	bucket := keys.HourBucket("s", moment).Key
	mem := &memory{
		hashes: map[string]map[string]int64{bucket: {"a": 3, "b": 4}},
		zset:   map[string]int64{"a": 100, "b": 200},
	}
	reader := newStore(t, mem)

	named, err := reader.Counts(t.Context(), "s", store.Hour, moment, moment.Add(time.Hour), []string{"b", "ghost"})
	require.NoError(t, err)
	assert.Equal(t, int64(4), named[0].Buckets[0].Count)
	assert.Zero(t, named[1].Buckets[0].Count)

	whole, err := reader.Counts(t.Context(), "s", store.Hour, moment, moment.Add(time.Hour), nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, []string{whole[0].Key, whole[1].Key})

	_, err = reader.Counts(t.Context(), "s", store.Granularity(9), moment, moment.Add(time.Hour), nil)
	require.ErrorIs(t, err, store.ErrInvalidGranularity)

	seen, err := reader.LastUsed(t.Context(), "s", []string{"a", "ghost"})
	require.NoError(t, err)
	assert.True(t, seen[0].Seen)
	assert.False(t, seen[1].Seen)
	assert.Equal(t, time.Unix(100, 0).UTC(), seen[0].At)

	all, err := reader.LastUsed(t.Context(), "s", nil)
	require.NoError(t, err)
	assert.Len(t, all, 2)
}

func TestStore_CommandErrors(t *testing.T) {
	t.Parallel()

	moment := time.Date(2099, 6, 15, 9, 0, 0, 0, time.UTC)
	cursor := store.EncodeCursor("s", 3, "c")

	tests := map[string]struct {
		call func(reader *kvstore.Store) error
		fail string
	}{
		"named counts": {fail: "HMGet", call: func(r *kvstore.Store) error {
			_, err := r.Counts(t.Context(), "s", store.Hour, moment, moment.Add(time.Hour), []string{"a"})

			return failed(err)
		}},
		"whole counts": {fail: "HScanWindow", call: func(r *kvstore.Store) error {
			_, err := r.Counts(t.Context(), "s", store.Hour, moment, moment.Add(time.Hour), nil)

			return failed(err)
		}},
		"named last use": {fail: "ZMScore", call: func(r *kvstore.Store) error {
			_, err := r.LastUsed(t.Context(), "s", []string{"a"})

			return failed(err)
		}},
		"whole last use": {fail: "ZScanAll", call: func(r *kvstore.Store) error {
			_, err := r.LastUsed(t.Context(), "s", nil)

			return failed(err)
		}},
		"first page": {fail: "ZRangeByScore", call: func(r *kvstore.Store) error {
			_, err := r.Scan(t.Context(), "s", moment, store.Page{})

			return failed(err)
		}},
		"rank of the cursor": {fail: "ZProbe", call: func(r *kvstore.Store) error {
			_, err := r.Scan(t.Context(), "s", moment, store.Page{Cursor: cursor})

			return failed(err)
		}},
		"entries after the cursor": {fail: "ZRange", call: func(r *kvstore.Store) error {
			_, err := r.Scan(t.Context(), "s", moment, store.Page{Cursor: cursor})

			return failed(err)
		}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			mem := &memory{zset: map[string]int64{"a": 1, "c": 3, "x": 4}, fail: map[string]bool{tt.fail: true}}

			err := tt.call(newStore(t, mem))
			require.ErrorIs(t, err, errBoom)
			assert.Contains(t, err.Error(), "usage test adapter")
		})
	}
}

func TestStore_ScanArguments(t *testing.T) {
	t.Parallel()

	reader := newStore(t, &memory{zset: map[string]int64{"a": 1}})
	before := time.Unix(100, 0)

	_, err := reader.Scan(t.Context(), "s", before, store.Page{Limit: -1})
	require.ErrorIs(t, err, store.ErrInvalidPage)

	_, err = reader.Scan(t.Context(), "s", before, store.Page{Cursor: "bad"})
	require.ErrorIs(t, err, store.ErrInvalidPage)

	got, err := reader.Scan(t.Context(), "s", time.Unix(2, 0), store.Page{Cursor: store.EncodeCursor("s", 5, "z")})
	require.NoError(t, err)
	assert.Empty(t, got.Keys, "a cursor past the end of the window lists nothing")
}

// walk lists the keys page by page.
func walk(t *testing.T, reader *kvstore.Store, limit int) []string {
	t.Helper()

	var keys []string

	page := store.Page{Limit: limit}

	for range 100 {
		got, err := reader.Scan(t.Context(), "s", time.Unix(1000, 0), page)
		require.NoError(t, err)

		for _, entry := range got.Keys {
			keys = append(keys, entry.Key)
		}

		if got.Next == "" {
			return keys
		}

		page.Cursor = got.Next
	}

	require.Fail(t, "the scan does not end")

	return keys
}

func TestStore_ScanPages(t *testing.T) {
	t.Parallel()

	zset := map[string]int64{}
	for i := range 25 {
		zset["k"+strconv.Itoa(100+i)] = int64(1 + i/5) // five flags share each second
	}

	want := make([]string, 0, len(zset))
	for _, member := range (&memory{zset: zset}).ordered() {
		want = append(want, member.Name)
	}

	for _, limit := range []int{1, 4, 5, 7, 100} {
		assert.Equal(t, want, walk(t, newStore(t, &memory{zset: zset}), limit), "limit %d", limit)
	}
}

// A cursor member that was used again (it has another score) or is gone is found by its place among the entries of its
// second, and a set that moves under every read fails with ErrScanMoved.
func TestStore_ScanMoves(t *testing.T) {
	t.Parallel()

	chain := func() map[string]int64 { return map[string]int64{"p": 1, "q": 2, "c": 3, "d": 3, "x": 4} }
	cursor := store.EncodeCursor("s", 3, "c")
	read := func(mem *memory) ([]store.KeyLastUsed, error) {
		got, err := newStore(t, mem).Scan(t.Context(), "s", time.Unix(100, 0), store.Page{Cursor: cursor})

		return got.Keys, failed(err)
	}

	t.Run("the cursor member has a new score", func(t *testing.T) {
		t.Parallel()

		mem := &memory{zset: chain()}
		mem.zset["c"] = 9

		got, err := read(mem)
		require.NoError(t, err)
		assert.Equal(t, "d", got[0].Key)
	})

	t.Run("the cursor member is gone", func(t *testing.T) {
		t.Parallel()

		mem := &memory{zset: chain()}
		delete(mem.zset, "c")

		got, err := read(mem)
		require.NoError(t, err)
		assert.Equal(t, []string{"d", "x"}, []string{got[0].Key, got[1].Key})
	})

	t.Run("a write between the rank and the read is retried", func(t *testing.T) {
		t.Parallel()

		mem := &memory{zset: chain()}
		mem.onRange = func(call int) {
			if call == 1 {
				mem.zset["a"] = 0
			}
		}

		got, err := read(mem)
		require.NoError(t, err)
		assert.Equal(t, "d", got[0].Key)
	})

	t.Run("the set moves under every read", func(t *testing.T) {
		t.Parallel()

		mem := &memory{zset: chain()}
		mem.onRange = func(call int) { mem.zset["z"+strconv.Itoa(call)] = 0 }

		_, err := read(mem)
		require.ErrorIs(t, err, store.ErrScanMoved)
	})
}
