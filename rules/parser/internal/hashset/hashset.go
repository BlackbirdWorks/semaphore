package hashset

import (
	"hash/maphash"
	"math"
	"math/bits"
	"strings"
)

const (
	// The open addressing table has at most 2/3 of its slots used, and at least minTableSize slots.
	loadNumerator   = 3
	loadDenominator = 2
	minTableSize    = 8
	// fibonacciMultiplier is 2^64 / golden ratio, the multiplier of the multiplicative (Fibonacci) hash.
	fibonacciMultiplier = 0x9E3779B97F4A7C15
	wordBits            = 64
)

func tableSize(n int) int {
	size := 1 << bits.Len(uint(n*loadNumerator/loadDenominator))

	return max(size, minTableSize)
}

// StrSet is a long string list stored in one allocation, plus an open addressing hash index over it. Compared with
// a []string and a map[string]struct{} it has no per-string allocation or header, and no map buckets: about 18 bytes
// per element for 8 byte strings instead of 75.
//
// The string hash is maphash, a fast, well mixed hash. Every set draws its own random seed, so lookups cannot be
// steered into long probe chains by crafted keys; the seed is state of the set, not of the package.
type StrSet struct {
	data string   // all elements, concatenated
	ends []uint32 // len n+1: element i is data[ends[i]:ends[i+1]], ends[0] = 0
	tab  []uint32 // open addressing slots: element index + 1, 0 = empty
	seed maphash.Seed
	mask uint64
}

// Has reports whether target is an element of the set.
func (s *StrSet) Has(target string) bool {
	for i := maphash.String(s.seed, target) & s.mask; ; i = (i + 1) & s.mask {
		e := s.tab[i]
		if e == 0 {
			return false
		}

		if s.at(e-1) == target {
			return true
		}
	}
}

// Slice expands the list, in the order of the elements, into a new []string (the strings share the packed data).
func (s *StrSet) Slice() []string {
	out := make([]string, len(s.ends)-1)
	for i := range out {
		out[i] = s.at(uint32(i))
	}

	return out
}

func (s *StrSet) at(i uint32) string { return s.data[s.ends[i]:s.ends[i+1]] }

// StrBuilder collects the elements of a StrSet. The zero value is not usable: start it with [StrBuilder.Init].
type StrBuilder struct {
	b    strings.Builder
	ends []uint32
}

// Init starts the build of a set of count strings with total bytes in all. It returns false when the set would not
// fit 32 bit offsets: the caller keeps the plain list then. The builder must not be copied after Init.
func (builder *StrBuilder) Init(count, total int) bool {
	if count >= math.MaxUint32 || total >= math.MaxUint32 {
		return false
	}

	builder.ends = make([]uint32, 1, count+1)
	builder.b.Grow(total)

	return true
}

// Add appends the next element. The elements must not be more than the count, nor longer in all than the total, that
// the builder was started with.
func (builder *StrBuilder) Add(s string) {
	_, _ = builder.b.WriteString(s)
	// Len() <= total < MaxUint32, checked in Init
	end := uint32(builder.b.Len()) //nolint:gosec // G115
	builder.ends = append(builder.ends, end)
}

// Build returns the set of the elements added. The builder must not be used afterwards.
func (builder *StrBuilder) Build() *StrSet {
	count := len(builder.ends) - 1
	set := &StrSet{seed: maphash.MakeSeed(), data: builder.b.String(), ends: builder.ends}
	size := tableSize(count)
	set.tab = make([]uint32, size)
	set.mask = uint64(size - 1) //nolint:gosec // G115: size >= 8 (tableSize), so size-1 >= 7

	for i := range count {
		slot := maphash.String(set.seed, set.at(uint32(i))) & set.mask
		for set.tab[slot] != 0 && set.at(set.tab[slot]-1) != set.at(uint32(i)) {
			slot = (slot + 1) & set.mask
		}

		// an element that is in the table already is not added again: equal elements all hash to one
		// slot, and a table that holds them all makes the build quadratic in the number of equal elements
		if set.tab[slot] == 0 {
			set.tab[slot] = uint32(i + 1)
		}
	}

	return set
}

// IntSet is a hash index over a long []int, which the caller keeps anyway. Slots come from Fibonacci hashing
// (multiply by 2^64/phi, keep the top bits).
type IntSet struct {
	ints  []int
	tab   []uint32 // element index + 1, 0 = empty
	shift uint
}

// NewIntSet indexes ints, which the set keeps and the caller must not change. It returns nil when the list has too
// many elements for 32 bit indexes: the caller keeps the plain list then.
func NewIntSet(ints []int) *IntSet {
	if len(ints) >= math.MaxUint32 {
		return nil
	}

	size := tableSize(len(ints))
	set := &IntSet{ints: ints, tab: make([]uint32, size), shift: uint(wordBits - bits.Len(uint(size-1)))}
	mask := uint64(size - 1) //nolint:gosec // G115: size >= 8 (tableSize), so size-1 >= 7

	for i, v := range ints {
		slot := set.slot(v)
		for set.tab[slot] != 0 && ints[set.tab[slot]-1] != v {
			slot = (slot + 1) & mask
		}

		// an element that is in the table already is not added again, see StrBuilder.Build
		if set.tab[slot] == 0 {
			set.tab[slot] = uint32(i + 1)
		}
	}

	return set
}

// Has reports whether target is an element of the set.
func (s *IntSet) Has(target int) bool {
	mask := uint64(len(s.tab) - 1) //nolint:gosec // G115: len(tab) >= 8 (tableSize), so len-1 >= 7
	for i := s.slot(target); ; i = (i + 1) & mask {
		e := s.tab[i]
		if e == 0 {
			return false
		}

		if s.ints[e-1] == target {
			return true
		}
	}
}

func (s *IntSet) slot(v int) uint64 {
	// uint64(v) reinterprets the bits of v for hashing; wrapping of negative values is the intent.
	return (uint64(v) * fibonacciMultiplier) >> s.shift //nolint:gosec // G115: bit reinterpretation
}
