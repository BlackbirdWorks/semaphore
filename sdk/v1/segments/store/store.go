// Package store is the port of the segment writer: the few operations that a store of segment members must offer. An
// adapter (package adapters/valkeystore) implements [Store] over one client library; the writer in the package above
// keeps all the logic (the diff, the choice between an in-place change and a swap, the version, the metadata), so a
// new adapter needs nothing but this interface. Package segmentstest has an in-memory store and a contract suite that
// every adapter must pass.
package store

import (
	"context"
	"iter"
	"time"
)

// Layout is how the members of a segment are stored.
type Layout string

const (
	// LayoutSet stores the members in one set.
	LayoutSet Layout = "set"
	// LayoutKeys stores one key for each member under a prefix.
	LayoutKeys Layout = "keys"
)

// Ref names the segment that a call is about.
type Ref struct {
	// Name is the name of the segment.
	Name string
	// Key is the key of the set, or the prefix of the member keys.
	Key string
	// Layout is how the members are stored.
	Layout Layout
	// Reserved are keys under the prefix of a keys layout segment that are not members (the metadata key, say). A scan
	// leaves them out.
	Reserved []string
}

// Change is a run of batches that a writer that holds the lock sends to the members of a segment.
type Change struct {
	// Token is the token that the lock of the segment must hold: otherwise nothing is written.
	Token string
	// Batches are the member ids, one command each; an adapter may send them in one pipeline.
	Batches [][]string
	// TTL is the new life of the lock.
	TTL time.Duration
	// Remove takes the members out instead of adding them.
	Remove bool
}

// Replacement is the whole new member list of a segment, swapped in at once.
type Replacement struct {
	// IDs are the members. A member may not be given twice.
	IDs iter.Seq[string]
	// Token is the token that the lock of the segment holds.
	Token string
	// BatchSize is how many ids an adapter writes in one command.
	BatchSize int
	// TTL is the life of the lock and of whatever the adapter stages.
	TTL time.Duration
	// AllowEmpty lets a list without a member empty the segment.
	AllowEmpty bool
}

// MetaWrite is what [Store.WriteMeta] records. The store counts the version.
type MetaWrite struct {
	// UpdatedAt is the time of the change, RFC 3339 in UTC.
	UpdatedAt string
	// Layout is "set" or "keys".
	Layout string
	// Mode is "snapshot" or "lookup".
	Mode string
	// Members is the number of members, or, when Relative is true, the change of that number (it never goes below zero).
	Members int64
	// Relative says that Members is a change, not the count.
	Relative bool
}

// Field is one name and value of the metadata hash.
type Field struct {
	Name, Value string
}

// Locker is the lock that lets one writer of a segment at a time work.
type Locker interface {
	// Lock takes the lock of the segment for the token, for ttl, and tells whether it is the token's: a second call
	// with the same token is answered true (a call whose reply was lost can be sent again), another token false.
	Lock(ctx context.Context, ref *Ref, token string, ttl time.Duration) (held bool, err error)
	// Unlock releases the lock if, and only if, it holds the token.
	Unlock(ctx context.Context, ref *Ref, token string) error
}

// Reader is the reads of a segment.
type Reader interface {
	// Scan reads the member ids a page at a time, with a cursor (never the whole set in one reply), and hands each page
	// to page. An id may come more than once. page returning an error stops the scan with that error.
	Scan(ctx context.Context, ref *Ref, page func(ids []string) error) error
	// Contains tells for each id whether it is a member, in one round trip.
	Contains(ctx context.Context, ref *Ref, ids []string) ([]bool, error)
	// Count counts the members. It may stop at limit (more is true when it did).
	Count(ctx context.Context, ref *Ref, limit int) (count int64, more bool, err error)
	// Value reads the version key; ok is false when it does not exist.
	Value(ctx context.Context, key string) (value string, ok bool, err error)
	// Meta reads the metadata hash; ok is false when it does not exist.
	Meta(ctx context.Context, key string) (fields []Field, ok bool, err error)
}

// Writer is the changes of a segment. Apply and Replace need the lock with the token of the writer.
type Writer interface {
	// Apply adds the batches (or removes them) if, and only if, the lock holds the token; held is false when it does
	// not, and nothing is written by the batch that found out. changed counts the ids that were new (or removed).
	Apply(ctx context.Context, ref *Ref, change *Change) (changed int64, held bool, err error)
	// Replace makes the members exactly the ids, so that a reader sees the old list or the new one and never a part.
	// It needs the lock with the token; it leaves it held.
	Replace(ctx context.Context, ref *Ref, rep *Replacement) error
	// Announce writes a value to the version key that the relays watch.
	Announce(ctx context.Context, key, value string) error
	// WriteMeta records a change in the metadata hash of a segment in one step: the version grows by one and the other
	// fields are set. It returns the new version.
	WriteMeta(ctx context.Context, key string, meta *MetaWrite) (version int64, err error)
}

// Store is what a store of segment members offers to the writer. Every method takes the context of the call. An error
// of an adapter names the command and never its arguments or a member id.
type Store interface {
	Locker
	Reader
	Writer
}
