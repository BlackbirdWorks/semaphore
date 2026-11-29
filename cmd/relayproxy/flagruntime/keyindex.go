package flagruntime

import "hash/maphash"

// keyIndex is the lookup table of the API keys of one [Runtime]. It makes a lookup cost a bounded amount whatever
// the key a client presents:
//
//   - a key longer than the longest configured key (any kind) is refused without being hashed: it can not be a
//     configured key, whatever it holds, so the cap never refuses a valid key and it is no fixed limit;
//   - the key is hashed once with a seeded hash (a random seed per index, so a client can not choose keys that
//     collide), and the table is keyed by the hash: O(1) among any number of keys;
//   - a key is compared with a configured one only when the hashes are equal, and the comparison reads every byte
//     (no early exit), so the time of a lookup does not depend on how much of a key is right.
//
// The index is immutable once built.
type keyIndex struct {
	byHash map[uint64][]keyEntry
	seed   maphash.Seed
	maxLen int
}

// keyEntry is a configured key. The entries of one hash are in precedence order: a flag set key wins over an admin key.
type keyEntry struct {
	set   *FlagSet
	key   string
	admin bool
}

// newKeyIndex indexes the keys of the flag sets and the admin keys.
func newKeyIndex(byKey map[string]*FlagSet, admin map[string]struct{}) *keyIndex {
	idx := &keyIndex{
		byHash: make(map[uint64][]keyEntry, len(byKey)+len(admin)),
		seed:   maphash.MakeSeed(),
	}

	add := func(entry keyEntry) {
		idx.maxLen = max(idx.maxLen, len(entry.key))
		hash := maphash.String(idx.seed, entry.key)
		idx.byHash[hash] = append(idx.byHash[hash], entry)
	}

	for key, set := range byKey {
		add(keyEntry{key: key, set: set})
	}

	for key := range admin {
		add(keyEntry{key: key, admin: true})
	}

	return idx
}

// find returns the entry of the key. It does not allocate.
func (idx *keyIndex) find(key string) (keyEntry, bool) {
	if len(key) > idx.maxLen {
		return keyEntry{}, false
	}

	for _, entry := range idx.byHash[maphash.String(idx.seed, key)] {
		if equalKeys(entry.key, key) {
			return entry, true
		}
	}

	return keyEntry{}, false
}

// equalKeys reports whether two keys are equal, reading every byte of both when their lengths are equal. The lengths
// are compared first: the two keys have the same hash by then, so a difference of length says nothing about a
// configured key that the hash did not.
func equalKeys(configured, presented string) bool {
	if len(configured) != len(presented) {
		return false
	}

	var diff byte

	for i := range len(configured) {
		diff |= configured[i] ^ presented[i]
	}

	return diff == 0
}
