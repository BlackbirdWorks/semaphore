// Package store is the port of the segment writer: the few operations that a store of segment members must offer. An
// adapter (package adapters/valkeystore) implements [Store] over one client library; the writer in the package above
// keeps all the logic (the diff, the choice between an in-place change and a swap, the version, the metadata), so a
// new adapter needs nothing but this interface. Package segmentstest has an in-memory store and a contract suite that
// every adapter must pass.
package store

import (
	"context"
	"errors"
	"iter"
	"strconv"
	"time"
)

// MetaFormat is the current metadata format version that readers and writers support.
const MetaFormat = 1

const (
	// ModeSnapshot is a segment that the relay pulls whole into memory.
	ModeSnapshot Mode = "snapshot"
	// ModeLookup is a segment that the relay asks the store for.
	ModeLookup Mode = "lookup"
)

const (
	// LayoutSet stores the members in one set.
	LayoutSet Layout = "set"
	// LayoutKeys stores one key for each member under a prefix.
	LayoutKeys Layout = "keys"
)

// ErrBadOptions is returned for a call that cannot be sent: a mutating call with no token, or with no segment;
// the adapter of the port answers it before it sends anything.
var ErrBadOptions = errors.New("segments: invalid call")

// ErrMaybeChanged is wrapped by an error of [Writer.Replace] that does not say whether the swap happened (the reply
// was lost, or a step after the swap failed): the writer then tells the relays, as for a partial change.
var ErrMaybeChanged = errors.New("segments: the store may have changed")

// ErrRefused is wrapped by an error of [Writer.Apply] or [Writer.Replace] that refused the change before it wrote
// anything (a set that would not fit the store): the writer then clears its pending mark and raises no signal.
var ErrRefused = errors.New("segments: the store refused the change before writing")

// ErrLockNotHeld is wrapped by an error of [Writer.Replace] that did not swap because the token does not hold a live
// lock (another token holds it, or it ended: a swap never takes a lock), and by the error of [Locker.Renew] when the
// token does not hold a live lock (it expired, or was taken over): nothing was written, and the writer reports its
// lock as lost.
var ErrLockNotHeld = errors.New("segments: the lock is held by another token")

// ErrUnsupported is returned by a store for a call that the layout of the segment cannot do: a whole replacement of
// the keys layout. Every adapter returns this one value.
var ErrUnsupported = errors.New("segments: the keys layout cannot be replaced whole")

// ErrNoUnlockedWrite is returned by a store that cannot write without a lock (see [Store.Add] and
// [Store.Remove]): a
// streamed [segments.Writer.ApplyFrom] needs it, the other calls do not.
var ErrNoUnlockedWrite = errors.New("segments: this store cannot write without a lock, so it cannot stream a list")

// ErrBadReply is returned when a store answers with something that is not what was asked, for example the wrong number
// of answers. Every adapter returns this one value, and [segments.ErrBadReply] is the same value.
var ErrBadReply = errors.New("segments: the store gave an unexpected reply")

// ErrBadMeta is returned by a store for a metadata record that cannot be read: a missing or malformed field. The error
// also matches the cause of the adapter. [segments.ErrBadMeta] is the same value.
var ErrBadMeta = errors.New("segments: the segment metadata is malformed")

// ErrUnsupportedFormat is returned by a store when a metadata record carries a format value other than [MetaFormat].
// [segments.ErrUnsupportedFormat] is the same value.
var ErrUnsupportedFormat = errors.New("segments: the segment metadata format is not supported")

// Mode is how the relay reads a segment, and so what a change must do: see [segments.Mode].
type Mode string

// Layout is how the members of a segment are stored.
type Layout string

// Ref names the segment that a call is about.
type Ref struct {
	// Name is the name of the segment.
	Name string
	// Key is the key of the set, or the prefix of the member keys.
	Key string
	// Layout is how the members are stored.
	Layout Layout
	// Reserved are keys under the prefix of a keys layout segment that are not members (the metadata key, the version
	// key, the lock key and the other import keys). A scan and a lookup leave them out. The writer never puts an empty
	// entry in it.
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
	// UpdatedAt is the time of the change, in UTC.
	UpdatedAt time.Time
	// Layout is how the members are stored.
	Layout Layout
	// Mode is [ModeSnapshot] or [ModeLookup].
	Mode Mode
	// CountSet is the set that the store counts in the same step as the record, for the count (Members and HasMembers
	// are then not used): the count is true at the moment of the write, whoever wrote last. The set must lie in the slot
	// of the metadata key. Nil counts nothing.
	CountSet *Ref
	// ClearPending is the pending id (see [Writer.SetPending]) that this write ends: the store removes the pending mark
	// in the same step when it still holds this id, and leaves a newer one. Empty removes nothing.
	ClearPending string
	// Epoch is the identity that the record gets when it has none: the store sets it in the same step as the rest of
	// the write and only when the record has no epoch, so that writers that create the record at once end with one, and
	// a record that has one keeps it for as long as it lives. Empty sets nothing.
	Epoch string
	// Normalize is the writer's id normalization setting ("none" or "trimLower"). Empty writes nothing.
	Normalize string
	// Writer is the writer's SDK version string, for people only. Empty writes nothing.
	Writer string
	// Members is the number of members after the change; it counts only when HasMembers is true.
	Members int64
	// Format is the metadata format version ([MetaFormat]). Zero writes nothing.
	Format int
	// MaxIDBytes is the writer's maximum normalized id length in bytes. Zero writes nothing.
	MaxIDBytes int
	// HasMembers says that Members is known. When it is false the store forgets the old count: a stale count is worse
	// than none.
	HasMembers bool
	// VersionOnly says that the writer no longer holds the lock (it was lost mid-call): the store raises the version
	// (so that relays read again) and sets nothing else of the record, because the new holder's layout, mode, count,
	// format, normalize, maxIdBytes and writer win. A store that cannot do that may ignore it. The pending mark is
	// still ended by [MetaWrite.ClearPending].
	VersionOnly bool
}

// Meta is the record of a segment that the writer keeps in the store.
type Meta struct {
	// UpdatedAt is the time of the last change, in UTC.
	UpdatedAt time.Time
	// Layout is how the members are stored.
	Layout Layout
	// Mode is [ModeSnapshot] or [ModeLookup].
	Mode Mode
	// Pending is the id of a change that was begun and not yet announced (see [Writer.SetPending]); empty when none.
	Pending string
	// Epoch is the identity of the record: set when the record is created, never changed after, and different for a
	// record that was lost and created again. Empty for a record written before the field existed (the next write sets
	// it).
	Epoch string
	// Normalize is the writer's id normalization setting ("none" or "trimLower"); empty when absent.
	Normalize string
	// Writer is the writer's SDK version string; empty when absent.
	Writer string
	// Version grows by one for each recorded change.
	Version int64
	// Members is the number of members after the last change; it counts only when HasMembers is true.
	Members int64
	// Format is 0 when absent (or non-integer invalid), 1 when explicitly 1, and >1 for a higher integer format.
	Format int
	// MaxIDBytes is the writer's maximum normalized id length in bytes; it counts only when HasMaxIDBytes is true.
	MaxIDBytes int
	// HasMembers says that Members is known.
	HasMembers bool
	// HasMaxIDBytes says that MaxIDBytes is present and valid.
	HasMaxIDBytes bool
	// FormatUnsupported is true when format was present and not canonical 1.
	FormatUnsupported bool
}

// Locker is the lock that lets one writer of a segment at a time work.
type Locker interface {
	// Lock takes the lock of the segment for the token, for ttl, and tells whether it is the token's: a second call
	// with the same token is answered true (a call whose reply was lost can be sent again), another token false. A lock
	// that has lived its ttl is free.
	Lock(ctx context.Context, ref *Ref, token string, ttl time.Duration) (held bool, err error)
	// Renew pushes the end of the lock to ttl from now, and succeeds only when the token still holds the lock and the
	// lock has not lived its ttl by the store's own reckoning. Otherwise it is an error that wraps [ErrLockNotHeld]
	// and changes nothing. It is strict on purpose: a lock that has expired is not taken again, even when no other
	// writer came in between (the writer cannot know that), because what the writer read while it was away may be
	// stale. [Locker.Lock] with the same token is only for a call that is sent again when its reply was lost.
	Renew(ctx context.Context, ref *Ref, token string, ttl time.Duration) error
	// Unlock releases the lock if, and only if, it holds the token.
	Unlock(ctx context.Context, ref *Ref, token string) error
}

// Reader is the reads of a segment.
type Reader interface {
	// Scan reads the member ids a page at a time, with a cursor (never the whole set in one reply), and hands each page
	// to page. An id may come more than once. page returning an error stops the scan with that error.
	//
	// The pages of one scan come from one server. A scan that could not go on there (a failover, a moved slot, a lost
	// connection) fails with an error that wraps segment.ErrScanInterrupted of modules/core/segment: the caller throws
	// away what it read and scans again.
	Scan(ctx context.Context, ref *Ref, page func(ids []string) error) error
	// Contains tells for each id whether it is a member, in one round trip.
	Contains(ctx context.Context, ref *Ref, ids []string) ([]bool, error)
	// Count counts the members. It may stop at limit: more is true when it did, and count is then at least limit;
	// otherwise count is exact. A missing segment has none. It should end with ctx: the count a writer makes for the
	// record of a change is not waited for longer, and a Count that goes on runs beside the writer's next calls. Stat and
	// a swap call Count directly and wait until it returns.
	Count(ctx context.Context, ref *Ref, limit int) (count int64, more bool, err error)
	// Value reads the version key; ok is false when it does not exist.
	Value(ctx context.Context, key string) (value string, ok bool, err error)
	// Meta reads the record of a change at key; ok is false when no change was recorded by [Writer.WriteMeta]. A pending
	// mark that was set before the first record is still returned in meta.Pending, with ok false.
	Meta(ctx context.Context, key string) (meta Meta, ok bool, err error)
}

// Writer is the changes of a segment.
//
// THE LOCK RULE. One lock for each segment lives in the store: taken once at the start of a call ([Locker.Lock]),
// about a minute long, renewed while the call writes ([Locker.Renew]), ended by time, advisory for everyone who does
// not use the SDK. Every method below that changes anything that belongs to a segment (its members, its metadata
// record, its pending mark, its version key) takes the token of the lock, and the store decides in the same step as
// the write, wherever it can, that this token holds a lock that has not ended. A write whose token does not is refused
// with an error that wraps [ErrLockNotHeld] (for [Writer.Apply] and [Writer.Replace] see their own comments), and
// nothing is changed. Where one step cannot cover the write (the member keys of the keys layout, which lie in other
// slots or items than the lock) the adapter renews the lock strictly right before every request that it sends, so that
// the window that is left is one request. A call with an empty token is refused with [ErrBadOptions]. Reads,
// [Locker.Lock] (it takes the lock), [Locker.Renew] and [Locker.Unlock] (it compares the token) are the only methods
// without a lease.
type Writer interface {
	// Apply adds the batches (or removes them) if, and only if, the lock holds the token; held is false when it does
	// not (it expired, or another writer took it), and nothing is written by the batch that found out. changed counts
	// the ids that were new (or removed). A set layout checks the lock in the same step as each batch. The keys layout
	// cannot (its member keys lie in other slots, or other items, than the lock): the adapter renews the lock, strictly,
	// right before each request that it sends, and sends bounded requests, so a lock lost after a check lets through
	// the one request that is in flight and no more.
	Apply(ctx context.Context, ref *Ref, change *Change) (changed int64, held bool, err error)
	// Check tells, before the writer has written anything, whether the store can hold the members that remain when the
	// change is done (the current members, less the removes, plus the adds). A store that has no limit on the size of a
	// segment answers nil. A store that has one refuses a list that would not fit with an error that wraps [ErrRefused],
	// so that nothing is half applied: the writer calls it once for the whole call, on the final list. It reads only.
	Check(ctx context.Context, ref *Ref, adds, removes iter.Seq[string]) error
	// Replace makes the members exactly the ids, so that a reader sees the old list or the new one and never a part.
	// It runs under the lock of the token: a lock that another token holds, or that has ended, is an error that wraps
	// [ErrLockNotHeld] and nothing changes (a swap never takes a lock). The lock stays with the token afterwards, so the
	// writer can record the change under it; the writer releases it with [Locker.Unlock].
	// A layout that cannot be swapped is an error. writes counts the commands it sent. Another writer may take the lock
	// once it is released and before the first writer records its change: the count that [Writer.WriteMeta] records is
	// taken at the write, so it stays true, but the order of the two records is not guaranteed.
	Replace(ctx context.Context, ref *Ref, rep *Replacement) (writes int64, err error)
	// Add adds the ids to the segment with no check of the lock, and returns how many were new. It is the write of a
	// streamed call that holds no lock while its batches run: two writers may both Add, and each id ends as the last
	// of them left it. A store that cannot write without a lock returns [ErrNoUnlockedWrite].
	Add(ctx context.Context, ref *Ref, ids []string) (changed int64, err error)
	// Remove is [Store.Add] for removal: it returns how many ids were removed.
	Remove(ctx context.Context, ref *Ref, ids []string) (changed int64, err error)
	// Announce writes a value to the version key that the relays watch, if the lease holds a live lock.
	Announce(ctx context.Context, lease *Lease, key, value string) error
	// WriteMeta records a change in one step: the version grows by one and the other fields are set. It returns the
	// new version. It is refused when the lease holds no live lock.
	WriteMeta(ctx context.Context, lease *Lease, key string, meta *MetaWrite) (version int64, err error)
	// SetPending records, durably in the store, that a change under way is not yet announced: the id replaces any
	// earlier one and the version is not touched. The call returns the id that it replaced (empty when there was none),
	// read and replaced in one step, so that a mark that another writer sets meanwhile is never replaced unseen. A
	// writer sets it after it holds the lock, before the first write of a changing call, and a successful announcement
	// clears it (see [MetaWrite.ClearPending]), so a writer that dies in between leaves the mark for the next call to
	// find. A writer that lost the lock can no longer touch the mark: it stays for the next writer or a bump.
	SetPending(ctx context.Context, lease *Lease, key, id string) (previous string, err error)
	// Concurrency is how many batches of a streamed call the store takes at once when the caller sets no number
	// ([segments.WithConcurrency]): 0 leaves it to the writer. A store whose batches can conflict with each other
	// (DynamoDB transactions that touch one item, counts that two batches both read before either writes) answers 1.
	Concurrency() int
	// ClearPending removes the pending mark if, and only if, it holds the id and the lease holds a live lock.
	ClearPending(ctx context.Context, lease *Lease, key, id string) error
}

// Store is what a store of segment members offers to the writer. Every method takes the context of the call. An error
// of an adapter names the command and never its arguments or a member id.
type Store interface {
	Locker
	Reader
	Writer
}

// EffectiveFormat returns the format number, treating an absent format as [MetaFormat].
func (m *Meta) EffectiveFormat() int {
	if !m.FormatUnsupported && m.Format == 0 {
		return MetaFormat
	}

	return m.Format
}

// FormatLabel returns a safe display label for the format: digits for a positive format, or "invalid".
func (m *Meta) FormatLabel() string {
	if m.FormatUnsupported && m.Format <= 0 {
		return "invalid"
	}

	return strconv.Itoa(m.EffectiveFormat())
}
