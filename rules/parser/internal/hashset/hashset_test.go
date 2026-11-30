package hashset_test

import (
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser/internal/hashset"
)

func seqInts(n int) []int {
	ints := make([]int, n)
	for i := range ints {
		ints[i] = i
	}

	return ints
}

func seqStrs(n int) []string {
	strs := make([]string, n)
	for i := range strs {
		strs[i] = "u" + strconv.Itoa(i)
	}

	return strs
}

func buildStrSet(tb testing.TB, strs []string) *hashset.StrSet {
	tb.Helper()

	total := 0
	for _, s := range strs {
		total += len(s)
	}

	var sb hashset.StrBuilder

	require.True(tb, sb.Init(len(strs), total))

	for _, s := range strs {
		sb.Add(s)
	}

	return sb.Build()
}

func TestNewIntSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		ints      []int
		wantHits  []int
		wantMiss  []int
		wantBytes int
	}{
		{
			name:      "a few elements",
			ints:      []int{3, 1, 4, 1, 5, 9, 2, 6},
			wantHits:  []int{3, 1, 4, 5, 9, 2, 6},
			wantMiss:  []int{0, 7, 8, 10, -1, math.MaxInt, math.MinInt},
			wantBytes: 4 * 16,
		},
		{
			name:      "extreme values",
			ints:      []int{math.MaxInt, math.MinInt, 0, -1},
			wantHits:  []int{math.MaxInt, math.MinInt, 0, -1},
			wantMiss:  []int{1, math.MaxInt - 1, math.MinInt + 1},
			wantBytes: 4 * 8,
		},
		{name: "empty list", ints: []int{}, wantMiss: []int{0, 1}, wantBytes: 4 * 8},
		{
			name:      "a long list",
			ints:      seqInts(1000),
			wantHits:  []int{0, 1, 500, 999},
			wantMiss:  []int{-1, 1000, 100000},
			wantBytes: 4 * 2048,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := hashset.NewIntSet(tt.ints)
			require.NotNil(t, set)

			for _, v := range tt.wantHits {
				assert.True(t, set.Has(v), "hit %d", v)
			}

			for _, v := range tt.wantMiss {
				assert.False(t, set.Has(v), "miss %d", v)
			}

			assert.Equal(t, tt.wantBytes, set.Bytes())
		})
	}
}

// TestIntSet_Has_everyElement checks that every element of long lists is found and no other number is.
func TestIntSet_Has(t *testing.T) {
	t.Parallel()

	for _, n := range []int{64, 300_000} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()

			set := hashset.NewIntSet(seqInts(n))
			require.NotNil(t, set)

			misses := 0

			for i := -n; i < 2*n; i++ {
				if has := set.Has(i); has != (i >= 0 && i < n) {
					misses++
				}
			}

			assert.Zero(t, misses, "numbers that are wrongly in or out of the set")
			assert.LessOrEqual(t, set.Bytes(), 16*n, "at most 4 slots of 4 bytes per element")
			assert.GreaterOrEqual(t, set.Bytes(), 6*n, "at least 1.5 slots of 4 bytes per element")
		})
	}
}

func TestStrBuilder_Init(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		count  int
		total  int
		wantOK bool
	}{
		{name: "small", count: 3, total: 12, wantOK: true},
		{name: "empty", count: 0, total: 0, wantOK: true},
		{name: "too many elements for 32 bit indexes", count: math.MaxUint32, total: 0, wantOK: false},
		{name: "too many bytes for 32 bit offsets", count: 1, total: math.MaxUint32, wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var sb hashset.StrBuilder

			assert.Equal(t, tt.wantOK, sb.Init(tt.count, tt.total))
		})
	}
}

func TestStrSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		strs      []string
		wantHits  []string
		wantMiss  []string
		wantBytes int
	}{
		{
			name:      "a few elements, with an empty one and a duplicate",
			strs:      []string{"a", "bc", "", "bc", "日本"},
			wantHits:  []string{"a", "bc", "", "日本"},
			wantMiss:  []string{"b", "c", "A", "日", "abc"},
			wantBytes: len("abcbc日本") + 4*6 + 4*8,
		},
		{
			name:      "no element",
			strs:      []string{},
			wantMiss:  []string{"", "a"},
			wantBytes: 4*1 + 4*8,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := buildStrSet(t, tt.strs)

			for _, v := range tt.wantHits {
				assert.True(t, set.Has(v), "hit %q", v)
			}

			for _, v := range tt.wantMiss {
				assert.False(t, set.Has(v), "miss %q", v)
			}

			assert.Equal(t, tt.strs, set.Slice())
			assert.Equal(t, tt.wantBytes, set.Bytes())
		})
	}
}

// TestStrSet_Bytes checks that a long list stays compact: the packed elements, their offsets and a table of 1.5 to
// 4 slots per element.
func TestStrSet_Bytes(t *testing.T) {
	t.Parallel()

	for _, n := range []int{1000, 300_000} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()

			strs := seqStrs(n)
			set := buildStrSet(t, strs)

			assert.Equal(t, strs, set.Slice())

			for _, s := range []string{"u0", "u" + strconv.Itoa(n/2), "u" + strconv.Itoa(n-1)} {
				assert.True(t, set.Has(s), s)
			}

			for _, s := range []string{"", "u", "U1", "u" + strconv.Itoa(n)} {
				assert.False(t, set.Has(s), s)
			}

			assert.LessOrEqual(t, float64(set.Bytes())/float64(n), 30.0, "bytes per element")
		})
	}
}
