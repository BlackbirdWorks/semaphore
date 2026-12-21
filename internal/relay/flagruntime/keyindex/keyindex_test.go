package keyindex_test

import (
	"math/rand/v2"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime/keyindex"
)

// reference is the lookup of the relay before the index: a map read, a repeated key keeps its first position.
func reference(keys map[string]int, key string) (int, bool) {
	pos, ok := keys[key]

	return pos, ok
}

// build returns the map of the keys and the index of the same keys.
func build(list []string) (map[string]int, *keyindex.Index) {
	keys := map[string]int{}

	for pos, key := range list {
		if _, dup := keys[key]; !dup {
			keys[key] = pos
		}
	}

	return keys, keyindex.New(list)
}

// presentations returns every way a client could present a key that is close to a configured one.
func presentations(configured []string) []string {
	out := []string{"", " ", "\x00", "nobody", strings.Repeat("z", 64<<10)}

	for _, key := range configured {
		out = append(out, key, key+"x", key+" ", " "+key, key+"\x00", strings.ToUpper(key), strings.ToLower(key),
			key+key, strings.Repeat(key, 3))

		if key == "" {
			continue
		}

		out = append(out, key[:len(key)-1], key[1:], key[:len(key)/2])

		for i := range len(key) {
			changed := []byte(key)
			changed[i] ^= 1
			out = append(out, string(changed))
		}
	}

	return out
}

// Whatever the keys, the index answers what a map of the same keys answers: no presented key is accepted that the map
// refuses, none is refused that it accepts, and the first entry of a key wins.
func TestIndex_SameAnswersAsTheMap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		keys []string
	}{
		{name: "no key"},
		{name: "one key", keys: []string{"tenant-key"}},
		{name: "shared prefixes", keys: []string{"key", "key-", "key-a", "key-ab", "key-abc"}},
		{name: "differ in the last byte", keys: []string{"0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44",
			"0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e45", "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e46"}},
		{name: "different lengths", keys: []string{"k", "kk", strings.Repeat("k", 100), strings.Repeat("k", 4096)}},
		{name: "empty key among others", keys: []string{"", "a"}},
		{name: "odd bytes", keys: []string{"é-ключ", "with space", "nul\x00byte", "\x00", "\xff\xfe", "A", "a"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			keys, idx := build(tt.keys)

			for _, key := range presentations(tt.keys) {
				want, wantOK := reference(keys, key)
				got, ok := idx.Find(key)

				assert.Equal(t, wantOK, ok, "accepted: %q", key)
				assert.Equal(t, want, got, "value: %q", key)
			}
		})
	}
}

// A generated set of configurations, with keys that collide on prefixes and lengths, answers as the map does.
func TestIndex_GeneratedConfigurations(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(1, 2))
	alphabet := []string{"a", "b", "-", "\x00", " ", "é", "A"}

	random := func() string {
		var out strings.Builder

		for range rng.IntN(12) {
			_, _ = out.WriteString(alphabet[rng.IntN(len(alphabet))])
		}

		return out.String()
	}

	checked := 0

	for range 300 {
		list := make([]string, rng.IntN(40))
		for i := range list {
			list[i] = random()
		}

		keys, idx := build(list)

		probes := presentations(nil)
		for range 60 {
			probes = append(probes, random())
		}

		for key := range keys {
			probes = append(probes, key)
			probes = append(probes, presentations([]string{key})...)
		}

		for _, key := range probes {
			want, wantOK := reference(keys, key)
			got, ok := idx.Find(key)

			require.Equal(t, wantOK, ok, "accepted: %q", key)
			require.Equal(t, want, got, "value: %q", key)

			checked++
		}
	}

	assert.Greater(t, checked, 100_000)
}

// Two keys with the same hash route each to its own position, the first entry of a repeated key wins, and a third key
// with the same hash is refused: a hash is a bucket, never the identity of a key.
func TestIndex_HashCollisions(t *testing.T) {
	t.Parallel()

	const firstKey = "first-key"

	idx := keyindex.NewWithHash(
		[]string{firstKey, "second-key", "third-key!", firstKey},
		func(string) uint64 { return 7 },
	)

	tests := []struct {
		name    string
		key     string
		wantPos int
		wantOK  bool
	}{
		{name: "first", key: firstKey, wantPos: 0, wantOK: true},
		{name: "second", key: "second-key", wantPos: 1, wantOK: true},
		{name: "third", key: "third-key!", wantPos: 2, wantOK: true},
		{name: "same hash, same length, unknown", key: "xxxxx-key!", wantOK: false},
		{name: "same hash, one byte changed", key: "first-kez", wantOK: false},
		{name: "same hash, prefix", key: "first-ke", wantOK: false},
		{name: "same hash, extension", key: "first-keyy", wantOK: false},
		{name: "longer than the longest", key: "first-key-and-more", wantOK: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			pos, ok := idx.Find(tt.key)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantPos, pos)
		})
	}
}

// Many goroutines read one index at once.
func TestIndex_ConcurrentReads(t *testing.T) {
	t.Parallel()

	idx := keyindex.New([]string{"a", "b"})

	var wg sync.WaitGroup

	for range 8 {
		wg.Go(func() {
			for range 1000 {
				pos, ok := idx.Find("b")
				assert.True(t, ok)
				assert.Equal(t, 1, pos)

				_, ok = idx.Find("c")
				assert.False(t, ok)
			}
		})
	}

	wg.Wait()
}

func TestIndex_MaxLen(t *testing.T) {
	t.Parallel()

	tests := []struct {
		idx  *keyindex.Index
		name string
		want int
	}{
		{name: "nil index"},
		{name: "empty index", idx: keyindex.New(nil)},
		{name: "single key", idx: keyindex.New([]string{"alpha"}), want: len("alpha")},
		{name: "multiple keys", idx: keyindex.New([]string{"a", "longest-key", "mid"}), want: len("longest-key")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.idx.MaxLen())
		})
	}
}

// A lookup of a key of a UUID's length, a hit, a miss and a key longer than every configured key.
func BenchmarkIndex_Find(b *testing.B) {
	const uuid = "0b3c1a52-9f1e-4d5a-8f0e-2a6d7c1b9e44"

	idx := keyindex.New([]string{uuid})

	const hit = "hit"

	for _, bench := range []struct{ name, key string }{
		{name: hit, key: uuid},
		{name: "miss", key: uuid[:35] + "5"},
		{name: "longer than every key", key: strings.Repeat("k", 64<<10)},
	} {
		b.Run(bench.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				if _, ok := idx.Find(bench.key); ok != (bench.name == hit) {
					require.Equal(b, bench.name == hit, ok)
				}
			}
		})
	}
}
