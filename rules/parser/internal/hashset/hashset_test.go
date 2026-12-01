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

	var builder hashset.StrBuilder

	require.True(tb, builder.Init(len(strs), total))

	for _, s := range strs {
		builder.Add(s)
	}

	return builder.Build()
}

func TestNewIntSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		ints     []int
		wantHits []int
		wantMiss []int
	}{
		{
			name:     "a few elements",
			ints:     []int{3, 1, 4, 1, 5, 9, 2, 6},
			wantHits: []int{3, 1, 4, 5, 9, 2, 6},
			wantMiss: []int{0, 7, 8, 10, -1, math.MaxInt, math.MinInt},
		},
		{
			name:     "extreme values",
			ints:     []int{math.MaxInt, math.MinInt, 0, -1},
			wantHits: []int{math.MaxInt, math.MinInt, 0, -1},
			wantMiss: []int{1, math.MaxInt - 1, math.MinInt + 1},
		},
		{name: "empty list", ints: []int{}, wantMiss: []int{0, 1}},
		{
			name:     "a long list",
			ints:     seqInts(1000),
			wantHits: []int{0, 1, 500, 999},
			wantMiss: []int{-1, 1000, 100000},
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
		})
	}
}

// TestIntSet_Has_everyElement checks that every element of long lists is found and no other number is.
func TestIntSet_Has(t *testing.T) {
	t.Parallel()

	for _, size := range []int{64, 300_000} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()

			set := hashset.NewIntSet(seqInts(size))
			require.NotNil(t, set)

			misses := 0

			for i := -size; i < 2*size; i++ {
				if has := set.Has(i); has != (i >= 0 && i < size) {
					misses++
				}
			}

			assert.Zero(t, misses, "numbers that are wrongly in or out of the set")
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

			var builder hashset.StrBuilder

			assert.Equal(t, tt.wantOK, builder.Init(tt.count, tt.total))
		})
	}
}

func TestStrSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		strs     []string
		wantHits []string
		wantMiss []string
	}{
		{
			name:     "a few elements, with an empty one and a duplicate",
			strs:     []string{"a", "bc", "", "bc", "éß"},
			wantHits: []string{"a", "bc", "", "éß"},
			wantMiss: []string{"b", "c", "A", "é", "abc"},
		},
		{
			name:     "no element",
			strs:     []string{},
			wantMiss: []string{"", "a"},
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
		})
	}
}

// TestStrSet_LongLists checks that the elements of long lists are found and no other string is.
func TestStrSet_LongLists(t *testing.T) {
	t.Parallel()

	for _, size := range []int{1000, 300_000} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()

			strs := seqStrs(size)
			set := buildStrSet(t, strs)

			assert.Equal(t, strs, set.Slice())

			for _, s := range []string{"u0", "u" + strconv.Itoa(size/2), "u" + strconv.Itoa(size-1)} {
				assert.True(t, set.Has(s), s)
			}

			for _, s := range []string{"", "u", "U1", "u" + strconv.Itoa(size)} {
				assert.False(t, set.Has(s), s)
			}
		})
	}
}

// TestIntSet_Duplicates checks that a list of equal elements builds in linear time (a table that holds every copy
// builds in quadratic time: this list of 300,000 would take minutes) and still finds each value.
func TestIntSet_Duplicates(t *testing.T) {
	t.Parallel()

	const size = 300_000

	ints := make([]int, size)
	for i := range ints {
		ints[i] = i % 3
	}

	set := hashset.NewIntSet(ints)
	require.NotNil(t, set)

	for v, want := range map[int]bool{0: true, 1: true, 2: true, 3: false, -1: false} {
		assert.Equal(t, want, set.Has(v), "value %d", v)
	}
}

// TestStrSet_Duplicates is TestIntSet_Duplicates for strings; the list keeps its copies.
func TestStrSet_Duplicates(t *testing.T) {
	t.Parallel()

	const size = 300_000

	strs := make([]string, size)
	for i := range strs {
		strs[i] = "u" + strconv.Itoa(i%3)
	}

	set := buildStrSet(t, strs)

	for v, want := range map[string]bool{"u0": true, "u1": true, "u2": true, "u3": false, "": false} {
		assert.Equal(t, want, set.Has(v), "value %q", v)
	}

	assert.Equal(t, strs, set.Slice())
}
