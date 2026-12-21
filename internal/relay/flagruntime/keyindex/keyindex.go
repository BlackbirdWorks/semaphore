// Package keyindex is the lookup table of API keys: a lookup costs a bounded amount whatever the key a client
// presents.
//
//   - a key longer than the longest configured key is refused without being hashed: it can not be a configured key,
//     whatever it holds, so the cap never refuses a valid key and it is no fixed limit;
//   - the key is hashed once with a seeded hash (a random seed per index, so a client can not choose keys that
//     collide), and the table is keyed by the hash: O(1) among any number of keys;
//   - a key is compared with a configured one only when the hashes are equal, against the full configured key, and
//     the comparison reads every byte (no early exit), so the time of a lookup does not depend on how much of a
//     key is right. A hash is a bucket, not an identity: every key of a hash is kept, none is replaced.
//
// An index is immutable once built: any number of goroutines may read it.
package keyindex

import (
	"hash/maphash"
)

// Index is the lookup table of a list of keys: Find returns the position of a key in the list.
type Index struct {
	hash   func(string) uint64
	byHash map[uint64][]entry
	maxLen int
}

type entry struct {
	key string
	pos int
}

// New indexes the keys with a random seeded hash. A key that is repeated keeps its first position.
func New(keys []string) *Index {
	seed := maphash.MakeSeed()

	return NewWithHash(keys, func(key string) uint64 { return maphash.String(seed, key) })
}

// NewWithHash is New with the hash function given: it exists so that a test can force collisions.
func NewWithHash(keys []string, hash func(string) uint64) *Index {
	idx := &Index{hash: hash, byHash: make(map[uint64][]entry, len(keys))}

	for pos, key := range keys {
		idx.maxLen = max(idx.maxLen, len(key))
		sum := hash(key)
		idx.byHash[sum] = append(idx.byHash[sum], entry{key: key, pos: pos})
	}

	return idx
}

// Find returns the position of the key in the list the index was built from. It does not allocate.
func (idx *Index) Find(key string) (int, bool) {
	if len(key) > idx.maxLen {
		return 0, false
	}

	for _, candidate := range idx.byHash[idx.hash(key)] {
		if equal(candidate.key, key) {
			return candidate.pos, true
		}
	}

	return 0, false
}

// MaxLen returns the length of the longest key in the index, or 0 when the index is empty.
func (idx *Index) MaxLen() int {
	if idx == nil {
		return 0
	}

	return idx.maxLen
}

// equal reports whether two keys are equal. It reads every byte of both when the lengths are equal, with no branch on
// the data (the same as [crypto/subtle.ConstantTimeCompare], without the copy of the strings to byte slices that
// allocates for a key longer than 32 bytes, a UUID among them). The lengths are compared first: the hashes are equal
// by now, so a difference of length says nothing the hash did not.
func equal(configured, presented string) bool {
	if len(configured) != len(presented) {
		return false
	}

	var diff byte

	for i := range len(configured) {
		diff |= configured[i] ^ presented[i]
	}

	return diff == 0
}
