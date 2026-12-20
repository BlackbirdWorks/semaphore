package ofrep

import (
	"crypto/rand"
	"encoding/binary"
	"math"
	"math/bits"
)

// The kinds of value: each is mixed first, so that "1", 1, true and a list that holds them do not meet.
const (
	tagScheme uint64 = iota + 1
	tagNull
	tagBool
	tagNumber
	tagString
	tagList
	tagObject
	tagEntry
)

const (
	laneLoSeed  uint64 = 0xcbf29ce484222325
	laneHiSeed  uint64 = 0x84222325cbf29ce4
	laneLoMul   uint64 = 0x9e3779b97f4a7c15
	laneHiMul   uint64 = 0xc2b2ae3d27d4eb4f
	laneLoShift        = 29
	laneHiShift        = 32
	laneHiTurn         = 23
	wordBytes          = 8
	byteBits           = 8
)

// maxHashDepth is the deepest nesting that is hashed. A context that nests deeper is not memoized (it has no hash):
// the body of such a request is decoded by the standard decoder, whose own limit is far above what the stack of a
// request should follow.
const maxHashDepth = 64

// A tagHash is a 128-bit non cryptographic hash, two 64-bit lanes that mix every word differently. It is a content
// fingerprint of a request, not a security feature: the tag goes back to the client that sent the inputs. The API key,
// which is one of them, is only mixed in, the tag does not carry it, and it is no SHA family hash of a secret.
//
// It stays hand-written: a two-seed hash/maphash version of hashValue (one Hash per node and lane) measured about 17
// times slower with 66 allocations where this one has none, and the hash is a per-process memo key that is never sent
// or compared across instances.
type tagHash struct{ lo, hi uint64 }

// A tagSeed makes the hashes of one memo its own. The mixer is public and the combination of the entries of an object
// is a sum, so with the constants alone a caller could build two contexts of one hash (a sum of 128-bit values is a
// knapsack that lattice reduction solves for a hundred entries); with a seed that is drawn when the memo is made and
// never leaves the process, nobody who sees only tags and answers can.
type tagSeed struct{ lo, hi uint64 }

// newTagSeed draws a seed at random.
func newTagSeed() tagSeed {
	var raw [2 * wordBytes]byte

	// crypto/rand.Read does not return an error: when the system has no randomness the program stops
	_, _ = rand.Read(raw[:])

	return tagSeed{lo: binary.LittleEndian.Uint64(raw[:wordBytes]), hi: binary.LittleEndian.Uint64(raw[wordBytes:])}
}

// newTagHash returns the hash of an empty input of a kind.
func (s tagSeed) newTagHash(kind uint64) tagHash {
	h := tagHash{lo: laneLoSeed ^ s.lo, hi: laneHiSeed ^ s.hi}
	h.word(kind)

	return h
}

// word mixes a 64-bit word.
func (h *tagHash) word(w uint64) {
	h.lo = (h.lo ^ w) * laneLoMul
	h.lo ^= h.lo >> laneLoShift
	h.hi = bits.RotateLeft64((h.hi+w)*laneHiMul, laneHiTurn)
	h.hi ^= h.hi >> laneHiShift
}

// count mixes a number of things; a negative one is mixed as zero (a length and a delay are not negative).
func (h *tagHash) count(n int) {
	h.word(uint64(max(n, 0)))
}

// flag mixes a boolean.
func (h *tagHash) flag(b bool) {
	if b {
		h.word(1)

		return
	}

	h.word(0)
}

// str mixes a string and its length, so that the end of a string is part of the hash (("ab","c") and ("a","bc")
// differ).
func (h *tagHash) str(text string) {
	h.word(uint64(len(text)))

	for len(text) >= wordBytes {
		h.word(word8(text))

		text = text[wordBytes:]
	}

	var tail uint64

	for i := range len(text) {
		tail |= uint64(text[i]) << (byteBits * uint(i))
	}

	h.word(tail)
}

// word8 reads the first 8 bytes of s as a little endian word.
func word8(s string) uint64 {
	_ = s[wordBytes-1]

	return uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
		uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
}

// sub mixes the hash of a part.
func (h *tagHash) sub(part tagHash) {
	h.word(part.lo)
	h.word(part.hi)
}

// hashValue is the canonical hash of a decoded JSON value: the keys of an object count in no order (the entries are
// summed), the elements of a list in theirs, and a number is its exact 64-bit float, so 1 and 1.0 are one value (the
// evaluation reads both as the integer 1) and "1" is another. It does not allocate. A value that JSON decoding does not
// produce has no hash: ok is false.
func (s tagSeed) hashValue(value any) (tagHash, bool) {
	return s.hashAt(value, 0)
}

// hashAt is hashValue for a value at depth levels of nesting.
func (s tagSeed) hashAt(value any, depth int) (tagHash, bool) {
	if depth > maxHashDepth {
		return tagHash{}, false
	}

	switch typed := value.(type) {
	case nil:
		return s.newTagHash(tagNull), true
	case bool:
		h := s.newTagHash(tagBool)
		h.flag(typed)

		return h, true
	case float64:
		h := s.newTagHash(tagNumber)
		h.word(math.Float64bits(typed))

		return h, true
	case int:
		// the whole numbers of a request context are ints once the context is built: they hash as the number they were
		h := s.newTagHash(tagNumber)
		h.word(math.Float64bits(float64(typed)))

		return h, true
	case string:
		h := s.newTagHash(tagString)
		h.str(typed)

		return h, true
	case []any:
		return s.hashList(typed, depth)
	case map[string]any:
		return s.hashObject(typed, depth)
	default:
		return tagHash{}, false
	}
}

func (s tagSeed) hashList(list []any, depth int) (tagHash, bool) {
	sum := s.newTagHash(tagList)
	sum.word(uint64(len(list)))

	for _, elem := range list {
		part, ok := s.hashAt(elem, depth+1)
		if !ok {
			return tagHash{}, false
		}

		sum.sub(part)
	}

	return sum, true
}

// hashObject sums the hashes of the entries, so the order of the keys, which a map does not have, is not part of it.
func (s tagSeed) hashObject(object map[string]any, depth int) (tagHash, bool) {
	var sum tagHash

	for key, elem := range object {
		part, ok := s.hashAt(elem, depth+1)
		if !ok {
			return tagHash{}, false
		}

		entry := s.newTagHash(tagEntry)
		entry.str(key)
		entry.sub(part)

		sum.lo += entry.lo
		sum.hi += entry.hi
	}

	h := s.newTagHash(tagObject)
	h.word(uint64(len(object)))
	h.sub(sum)

	return h, true
}
