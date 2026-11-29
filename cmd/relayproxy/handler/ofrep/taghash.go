package ofrep

import (
	"math"
	"math/bits"
)

// A tagHash is a 128-bit non cryptographic hash, two 64-bit lanes that mix every word differently. It is a content
// fingerprint of a request, not a security feature: the tag goes back to the client that sent the inputs. The API key,
// which is one of them, is only mixed in, the tag does not carry it, and it is no SHA family hash of a secret.
type tagHash struct{ lo, hi uint64 }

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
	hexDigits          = "0123456789abcdef"
	byteBits           = 8
	nibbleBits         = 4
	hexPerWord         = 16
)

// newTagHash returns the hash of an empty input of a kind.
func newTagHash(kind uint64) tagHash {
	h := tagHash{lo: laneLoSeed, hi: laneHiSeed}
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
func (h *tagHash) str(s string) {
	h.word(uint64(len(s))) //nolint:gosec // a length is not negative

	for len(s) >= wordBytes {
		h.word(word8(s))

		s = s[wordBytes:]
	}

	var tail uint64

	for i := range len(s) {
		tail |= uint64(s[i]) << (byteBits * uint(i))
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

// hex is the 32 hexadecimal digits of the hash.
func (h *tagHash) hex() string {
	var out [2 * hexPerWord]byte

	put := func(offset int, w uint64) {
		for i := hexPerWord - 1; i >= 0; i-- {
			out[offset+i] = hexDigits[w&0xf]
			w >>= nibbleBits
		}
	}

	put(0, h.lo)
	put(hexPerWord, h.hi)

	return string(out[:])
}

// hashValue is the canonical hash of a decoded JSON value: the keys of an object count in no order (the entries are
// summed), the elements of a list in theirs, and a number is its exact 64-bit float, so 1 and 1.0 are one value (the
// evaluation reads both as the integer 1) and "1" is another. It does not allocate. A value that JSON decoding does not
// produce has no hash: ok is false.
func hashValue(value any) (tagHash, bool) {
	switch typed := value.(type) {
	case nil:
		return newTagHash(tagNull), true
	case bool:
		h := newTagHash(tagBool)
		h.flag(typed)

		return h, true
	case float64:
		h := newTagHash(tagNumber)
		h.word(math.Float64bits(typed))

		return h, true
	case string:
		h := newTagHash(tagString)
		h.str(typed)

		return h, true
	case []any:
		return hashList(typed)
	case map[string]any:
		return hashObject(typed)
	default:
		return tagHash{}, false
	}
}

func hashList(list []any) (tagHash, bool) {
	h := newTagHash(tagList)
	h.word(uint64(len(list))) //nolint:gosec // a length is not negative

	for _, elem := range list {
		part, ok := hashValue(elem)
		if !ok {
			return tagHash{}, false
		}

		h.sub(part)
	}

	return h, true
}

// hashObject sums the hashes of the entries, so the order of the keys, which a map does not have, is not part of it.
func hashObject(object map[string]any) (tagHash, bool) {
	var sum tagHash

	for key, elem := range object {
		part, ok := hashValue(elem)
		if !ok {
			return tagHash{}, false
		}

		entry := newTagHash(tagEntry)
		entry.str(key)
		entry.sub(part)

		sum.lo += entry.lo
		sum.hi += entry.hi
	}

	h := newTagHash(tagObject)
	h.word(uint64(len(object))) //nolint:gosec // a length is not negative
	h.sub(sum)

	return h, true
}
