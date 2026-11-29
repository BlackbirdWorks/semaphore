package flagruntime

import (
	"crypto/sha256"
	"crypto/subtle"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// hashedKey is an entry {id, sha256, expires} of a flag set as the builder keeps it. expires is the Unix time in
// nanoseconds; zero means the entry does not expire.
type hashedKey struct {
	id      string
	digest  [sha256.Size]byte
	expires int64
}

// KeyEntry is the routing of an entry {id, sha256, expires}. It is immutable.
type KeyEntry struct {
	// Expires is the instant from which the entry is rejected; zero means never.
	Expires time.Time
	// Set is the flag set of the entry.
	Set *FlagSet
	// ID names the entry in logs and metrics. A plain key has no id and no KeyEntry.
	ID     string
	digest [sha256.Size]byte
}

// Expired says whether the entry is rejected at the instant now: an entry expires at its Expires instant.
func (e *KeyEntry) Expired(now time.Time) bool {
	return !e.Expires.IsZero() && !now.Before(e.Expires)
}

// route adds the entries of the spec to the table, for the flag set.
func (s *setSpec) route(table map[[sha256.Size]byte]*KeyEntry, set *FlagSet) {
	for _, item := range s.hashed {
		entry := &KeyEntry{Set: set, ID: item.id, digest: item.digest}
		if item.expires != 0 {
			entry.Expires = time.Unix(0, item.expires).UTC()
		}

		table[item.digest] = entry
	}
}

// keyCount is the number of keys of the flag set: plain keys and entries.
func (s *setSpec) keyCount() int { return len(s.keys) + len(s.hashed) }

// lookupDigest finds the entry of a presented key that is not a plain key. The digest of the key is looked up in
// the table, and the stored digest is compared with it in constant time on a hit. An expired entry is not
// returned. It reads the clock only on a hit and does nothing when no flag set has an entry.
func (r *Runtime) lookupDigest(key string) (*KeyEntry, bool) {
	if len(r.ByDigest) == 0 {
		return nil, false
	}

	digest := controlplane.HashKey(key)

	entry, ok := r.ByDigest[digest]
	if !ok || subtle.ConstantTimeCompare(digest[:], entry.digest[:]) != 1 {
		return nil, false
	}

	if entry.Expired(clock.Now()) {
		return nil, false
	}

	return entry, true
}

// keyless says whether the definition declares no key at all, plain or entry: such a flag set serves the requests
// without a key. A flag set that lost every key to another flag set still declares them, so it never becomes public.
func (s *setSpec) keyless() bool { return len(s.declKeys) == 0 && len(s.declHashed) == 0 }

// sameKeys says whether two definitions hold the same plain keys and entries.
func (s *setSpec) sameKeys(other *setSpec) bool {
	return slices.Equal(s.keys, other.keys) && slices.Equal(s.hashed, other.hashed)
}
