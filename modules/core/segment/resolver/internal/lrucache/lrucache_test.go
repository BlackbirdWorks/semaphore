package lrucache_test

import (
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/lrucache"
)

const (
	testTTL         = 30 * time.Second
	testNegativeTTL = 5 * time.Second
)

// base is a fixed instant of the tests: the cache only compares the instants it is given.
func base() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }

func hourly(maxEntries, shards int) lrucache.Config {
	return lrucache.Config{MaxEntries: maxEntries, Shards: shards, TTL: time.Hour, NegativeTTL: time.Hour}
}

func TestCache_Get(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		at        time.Duration
		state     segment.State
		wantState segment.State
		wantHit   bool
	}{
		{
			name: "member just before its TTL", state: segment.Member, at: testTTL - 1,
			wantState: segment.Member, wantHit: true,
		},
		{name: "member at its TTL", state: segment.Member, at: testTTL, wantState: segment.Unknown},
		{
			name: "not member just before its negative TTL", state: segment.NotMember, at: testNegativeTTL - 1,
			wantState: segment.NotMember, wantHit: true,
		},
		{
			name:      "not member at its negative TTL",
			state:     segment.NotMember,
			at:        testNegativeTTL,
			wantState: segment.Unknown,
		},
		{name: "unknown is never cached", state: segment.Unknown, wantState: segment.Unknown},
		{name: "a state that is not valid is never cached", state: segment.State(9), wantState: segment.Unknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cch := lrucache.New(lrucache.Config{
				MaxEntries: 10, Shards: 1, TTL: testTTL, NegativeTTL: testNegativeTTL,
			})
			cch.Put("k", tt.state, base())

			got, hit := cch.Get("k", base().Add(tt.at))

			assert.Equal(t, tt.wantState, got)
			assert.Equal(t, tt.wantHit, hit)
		})
	}
}

func TestCache_Put(t *testing.T) {
	t.Parallel()

	// an operation of a row: a Put of key with state, or a Get of key when get is true
	type op struct {
		key   string
		state segment.State
		get   bool
	}

	tests := []struct {
		wantHits     map[string]bool
		wantStates   map[string]segment.State
		name         string
		ops          []op
		generated    int
		maxEntries   int
		shards       int
		wantLen      int
		wantAtMostLn int
	}{
		{
			name:       "evicts the least recently used",
			maxEntries: 2, shards: 1,
			ops: []op{
				{key: "a", state: segment.Member}, {key: "b", state: segment.Member},
				{key: "a", get: true}, // a is now the most recent
				{key: "c", state: segment.NotMember},
			},
			wantHits:   map[string]bool{"a": true, "b": false, "c": true},
			wantStates: map[string]segment.State{"c": segment.NotMember},
			wantLen:    2, wantAtMostLn: 2,
		},
		{
			name:       "an update keeps one entry",
			maxEntries: 2, shards: 1,
			ops: []op{
				{key: "a", state: segment.Member}, {key: "b", state: segment.Member},
				{key: "a", state: segment.NotMember},
			},
			wantHits:   map[string]bool{"a": true, "b": true},
			wantStates: map[string]segment.State{"a": segment.NotMember},
			wantLen:    2, wantAtMostLn: 2,
		},
		{name: "one entry over many shards", maxEntries: 1, shards: 16, generated: 3, wantAtMostLn: 1},
		{name: "fewer entries than shards", maxEntries: 7, shards: 16, generated: 21, wantAtMostLn: 7},
		{name: "entries not a multiple of the shards", maxEntries: 10, shards: 3, generated: 30, wantAtMostLn: 10},
		{name: "as many entries as shards", maxEntries: 16, shards: 16, generated: 48, wantAtMostLn: 16},
		{name: "one more entry than shards", maxEntries: 17, shards: 16, generated: 51, wantAtMostLn: 17},
		{name: "a hundred entries", maxEntries: 100, shards: 16, generated: 300, wantAtMostLn: 100},
		{name: "the default size", maxEntries: 10000, shards: 16, generated: 30000, wantAtMostLn: 10000},
		{name: "one shard holds the whole bound", maxEntries: 5, shards: 1, generated: 15, wantLen: 5, wantAtMostLn: 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cch := lrucache.New(hourly(tt.maxEntries, tt.shards))

			for _, step := range tt.ops {
				if step.get {
					_, hit := cch.Get(step.key, base())
					require.True(t, hit, step.key)

					continue
				}

				cch.Put(step.key, step.state, base())
			}

			for i := range tt.generated {
				cch.Put("key-"+strconv.Itoa(i), segment.Member, base())
				require.LessOrEqual(t, cch.Len(), tt.wantAtMostLn, "the bound, after %d puts", i+1)
			}

			gotHits, gotStates := readBack(cch, tt.wantHits, tt.wantStates)

			if len(tt.wantHits) == 0 {
				assert.Empty(t, gotHits)
				assert.Empty(t, gotStates)
			} else {
				assert.Equal(t, tt.wantHits, gotHits)
				assert.Equal(t, tt.wantStates, gotStates)
			}

			if tt.wantLen != 0 {
				assert.Equal(t, tt.wantLen, cch.Len())
			}
		})
	}
}

// readBack reads the keys of wantHits: whether each is a hit, and the state of the ones that wantStates names.
func readBack(
	cch *lrucache.Cache, wantHits map[string]bool, wantStates map[string]segment.State,
) (map[string]bool, map[string]segment.State) {
	gotHits := make(map[string]bool, len(wantHits))
	gotStates := make(map[string]segment.State, len(wantStates))

	for key := range wantHits {
		state, hit := cch.Get(key, base())
		gotHits[key] = hit

		if _, want := wantStates[key]; want {
			gotStates[key] = state
		}
	}

	return gotHits, gotStates
}

func TestCache_Clear(t *testing.T) {
	t.Parallel()

	cch := lrucache.New(hourly(10, 2))

	cch.Put("a", segment.Member, base())
	cch.Put("b", segment.NotMember, base())
	require.Equal(t, 2, cch.Len())

	cch.Clear()

	_, hit := cch.Get("a", base())

	assert.Equal(t, 0, cch.Len())
	assert.False(t, hit)
}

func TestCache_SetVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantCurrent    string
		tokens         []string
		wantChanged    []bool
		wantGeneration uint64
		wantHit        bool
	}{
		{name: "the same token changes nothing", tokens: []string{""}, wantChanged: []bool{false}, wantHit: true},
		{
			name: "a new token makes the old entries misses", tokens: []string{"v1"}, wantChanged: []bool{true},
			wantCurrent: "v1", wantGeneration: 1,
		},
		{
			name: "a token that comes back is a new generation", tokens: []string{"v1", "v2", "v1"},
			wantChanged: []bool{true, true, true}, wantCurrent: "v1", wantGeneration: 3,
		},
		{
			name: "a repeated token is not a change", tokens: []string{"v1", "v1"}, wantChanged: []bool{true, false},
			wantCurrent: "v1", wantGeneration: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cch := lrucache.New(hourly(10, 1))
			cch.Put("a", segment.Member, base())

			got := make([]bool, 0, len(tt.tokens))
			for _, token := range tt.tokens {
				got = append(got, cch.SetVersion(token))
			}

			_, hit := cch.Get("a", base())

			assert.Equal(t, tt.wantChanged, got)
			assert.Equal(t, tt.wantCurrent, cch.Current())
			assert.Equal(t, tt.wantGeneration, cch.Generation())
			assert.Equal(t, tt.wantHit, hit)
		})
	}
}

// TestCache_EntryMemory measures the heap that a full cache holds for each entry, for three sizes of id. The numbers
// are in the documentation: the test pins them to a generous ceiling, so a change that makes an entry much larger
// is seen.
//
//nolint:paralleltest // the heap is read from the whole process
func TestCache_EntryMemory(t *testing.T) {
	const entries = 20000

	for _, idBytes := range []int{16, 64, 512} {
		cch := lrucache.New(hourly(entries, 16))
		keys := make([]string, entries)

		for i := range keys {
			keys[i] = strings.Repeat("x", idBytes-len(strconv.Itoa(i))) + strconv.Itoa(i)
		}

		runtime.GC()

		var before, after runtime.MemStats

		runtime.ReadMemStats(&before)

		for _, key := range keys { // the keys exist already: the cache keeps the same strings
			cch.Put(key, segment.Member, base())
		}

		runtime.GC()
		runtime.ReadMemStats(&after)

		held := cch.Len()
		perEntry := (float64(after.HeapAlloc) - float64(before.HeapAlloc)) / float64(held)

		assert.LessOrEqual(t, held, entries, "the bound")
		assert.Greater(t, held, entries*9/10, "the shards are almost full")
		assert.Less(
			t,
			perEntry,
			200.0,
			"the bytes of the cache for an entry, without the id that the caller owns (%d byte ids)",
			idBytes,
		)

		runtime.KeepAlive(keys)
	}
}
