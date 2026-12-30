package segment

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"time"
)

// MetaFormat is the current metadata format version that readers and writers support.
const MetaFormat = 1

// MaxScanRestarts is how many times [ReadScan] starts an interrupted read again before it gives up.
const MaxScanRestarts = 2

// ErrSegmentMissing is yielded by [SnapshotSource.Members] for a segment that does not exist in the store. A segment
// that exists and has no member yields nothing: missing and empty are different. What a missing segment means (no
// member by default, or Unknown) is the policy of the consumer, see [MissingKey].
var ErrSegmentMissing = errors.New("the segment does not exist in the store")

// ErrScanInterrupted is wrapped by the error of [SnapshotSource.Members] when the read could not continue on the server
// and connection it started on: the store redirected it, or the connection was lost or replaced between two pages. A
// scan cursor only means something to the server that returned it, so the members read so far are not a part of any
// set: the caller throws them away and reads again from the start, see [ReadScan].
var ErrScanInterrupted = errors.New("the read of the members was interrupted and has to start again")

// ErrNoVersion is wrapped by the error of a [Versioner] that has no version for the segment (no version key is
// configured). A snapshot holder then cannot tell a change and pulls the members on every Refresh: that costs one full
// read for each poll.
var ErrNoVersion = errors.New("the segment has no version")

// ErrUnsupportedMode is wrapped by the error of [RequireMode].
var ErrUnsupportedMode = errors.New("the store does not support the segment mode")

// ErrUnsupportedFormat is returned when a segment metadata record specifies a format other than [MetaFormat] (or a
// value that is not a canonical positive integer). It satisfies [IsStoreAnswered] so one unsupported segment does not
// mark the store connection down.
var ErrUnsupportedFormat error = unsupportedFormatError("the segment metadata format is not supported")

type unsupportedFormatError string

// Versioner tells the current version of a segment. It is the baseline of change detection: a caller polls it off the
// request path. A token is opaque and only compared for equality; a segment that has no version yet has a fixed token
// of the store (not an error), so "never bumped" is stable. A store may instead report a segment that does not exist
// with [ErrSegmentMissing]: that is an answer, not a failure, and a snapshot holder treats it like a stream that
// reports it. A writer that deletes or replaces a segment must change its version: a holder that sees the same token
// does not pull again, so a deletion under an unchanged token is not seen. Version must honour ctx and be safe for
// concurrent use.
type Versioner interface {
	Version(ctx context.Context, segment string) (string, error)
}

// SnapshotSource is the contract of a store that serves the snapshot mode. Version is the cheap change token;
// Members streams the members, never as one slice: a failure while streaming is yielded as ("", err) and ends the
// sequence, a segment that does not exist yields ("", [ErrSegmentMissing]) and an existing empty one yields nothing.
// The caller reads the version before the members, so a write between the two is picked up by the next poll. A read
// that fails with [ErrScanInterrupted] is thrown away and started again, see [ReadScan].
type SnapshotSource interface {
	Versioner
	Members(ctx context.Context, segment string) iter.Seq2[string, error]
}

// Change reports that a segment is now at Version.
type Change struct {
	Segment string
	Version string
}

// ChangeNotifier is implemented by a store that can tell that a segment changed, instead of being polled. The
// subscription starts when Changes returns and ends with ctx; the sequence yields ("", err) on a failure of the
// subscription and then ends. A consumer that misses a change is still correct when it also polls.
type ChangeNotifier interface {
	Changes(ctx context.Context) (iter.Seq2[Change, error], error)
}

// StoreCapabilities states what a kind of segment store can serve: a field is nil for a behaviour that the kind has
// not. The adapter of a kind builds it (for example redissegment.Capabilities) with values of its own type, so the
// compiler checks that the type has what the field says, and nothing is found by a type assertion. The values are only
// read for whether they are set: a nil pointer of the type is enough, no connection is opened and no method is called.
// The zero StoreCapabilities is a kind that serves no segment (a bucket, a stream).
type StoreCapabilities struct {
	// Provider is set for a kind that serves the lookup mode.
	Provider Provider
	// Source is set for a kind that serves the snapshot mode.
	Source SnapshotSource
	// Versioner is set for a kind that can tell versions (a segment with a version key needs one).
	Versioner Versioner
	// Sizer is set for a kind that can tell how many members a set segment has, which lets the resolver of a lookup
	// segment hold a small set whole (it needs Source too, to read the members). A kind that has no cheap count leaves
	// it nil and its segments are looked up one id at a time.
	Sizer Sizer
	// Meta is set for a kind that can read the metadata that a segment writer records next to a segment (see
	// [MetaWatcher]); a snapshot segment whose definition declares no version then follows it.
	Meta MetaWatcher
	// LookupLayout is the layout that a lookup segment of the kind has when its definition names none: empty means
	// [LayoutSet] (Redis, Valkey); DynamoDB says [LayoutKeys]. The relay reads it to tell whether a changed definition
	// changes where the members are read.
	LookupLayout Layout
	// RefusesKey is true for a kind whose segments are named by the segment name: a definition of such a kind that
	// gives a key is refused, because the key would be ignored.
	RefusesKey bool
	// MetaForUncached is true for a store that has a cache of its own in front of the lookups (DAX): the relay then reads
	// the metadata of the segment writer for every lookup segment that declares no version, with or without a cache of
	// the relay, so that a change of the members is seen and the store cache can be bypassed for a while.
	MetaForUncached bool
	// VersionerKeepsState is true for a kind whose provider acts itself on a version that it reads (DynamoDB reads with
	// consistency for a while after the version moved): each provider then reads its own, never one that another read.
	VersionerKeepsState bool
	// LookupBound (optional) is the time that a lookup of this store may take: the lookupTimeout of its connection. The
	// resolver passes the smaller of this and its CallTimeout to the store, and waiters and the overdue check allow
	// resolver.DefaultWaitGrace (50ms) past it. A client library can
	// block a call where its context does not reach (valkey-go waits for room in the ring of a connection that does not
	// answer): the provider's own timeout then never fires, and without this bound every evaluation waits for the
	// CallTimeout of the resolver (2s by default). Zero means no bound beyond the CallTimeout.
	LookupBound time.Duration
}

// SDKMeta is what the segment writer recorded about a segment after its last change, as the relay read it.
type SDKMeta struct {
	// UpdatedAt is the time of the last change, in UTC.
	UpdatedAt time.Time
	// Layout is the layout recorded by the writer ("set" or "keys"); empty when absent.
	Layout string
	// Mode is the mode recorded by the writer ("snapshot" or "lookup"); empty when absent.
	Mode string
	// Normalize is the id normalization recorded by the writer ("none" or "trimLower"); empty when absent.
	Normalize string
	// Writer is the writer's SDK version string, for people only; empty when absent.
	Writer string
	// Version grows by one for each change that the writer made.
	Version int64
	// Members is the number of members after the last change; it counts only when HasMembers is true.
	Members int64
	// Format is 0 when absent (or non-integer invalid), 1 when explicitly "1", and >1 for a higher integer format.
	Format int
	// MaxIDBytes is the writer's maximum id length in bytes; it counts only when HasMaxIDBytes is true.
	MaxIDBytes int
	// HasMembers says that the writer counted the members.
	HasMembers bool
	// HasMaxIDBytes says that the writer recorded a valid non-negative integer maxIdBytes hint.
	HasMaxIDBytes bool
	// Pending is true while a change is begun and not yet announced: a writer is mid-change, or died before it
	// announced. Nothing is done about it, the next call of the writer announces.
	Pending bool
	// Stale is true while the last read of the metadata failed: the other fields are then the last good read, not the
	// state of the store.
	Stale bool
	// FormatUnsupported is true when format was present and not canonical "1".
	FormatUnsupported bool
}

// MetaWatcher reads the metadata of the segments that follow it, all in one round trip, and keeps what it read. A
// snapshot segment that follows it takes the version of the metadata as its version token ([Versioner]), so the set is
// pulled when the writer changed it and not on every refresh. A segment with no metadata (written by hand) has the
// error [ErrNoVersion] as before. The calls are safe for concurrent use.
type MetaWatcher interface {
	// RefreshMeta reads the metadata of every segment that follows it, with one round trip. A metadata that cannot be
	// decoded is read as absent and reported once, in the error, until it is readable again. A store that fails keeps
	// what was read before for [MetaWatcher.MetaOf], but the version of every segment that follows it is an error
	// until a refresh works: what was read before is never a fresh version.
	RefreshMeta(ctx context.Context) error
	// MetaOf returns the metadata that the last RefreshMeta read for the segment; false when there is none, or the
	// segment does not follow it.
	MetaOf(segment string) (SDKMeta, bool)
}

// Sizer tells the number of members of a set segment with one cheap read of the store. It is the size check of the
// resolver that holds a small lookup set in memory: the check runs off the request path.
type Sizer interface {
	// Size returns the number of members of the segment, and 0 for a segment that does not exist (an empty set does
	// not exist in the store). It returns an error for a store failure and for a key that holds another kind of value
	// (see [IsStoreAnswered]). It must honour ctx and be safe for concurrent use.
	Size(ctx context.Context, segment string) (int, error)
}

func (e unsupportedFormatError) Error() string { return string(e) }

func (unsupportedFormatError) StoreAnswered() bool { return true }

// HasVersion reports whether the writer has announced a change: the hash of a segment that is being written for the
// first time holds only the pending mark, and has no version yet.
func (m *SDKMeta) HasVersion() bool {
	return m.Version != 0 || !m.UpdatedAt.IsZero()
}

// EffectiveFormat returns the format number, treating an absent format as [MetaFormat].
func (m *SDKMeta) EffectiveFormat() int {
	if !m.FormatUnsupported && m.Format == 0 {
		return MetaFormat
	}

	return m.Format
}

// FormatLabel returns a safe display label for the format: digits for a positive format, or "invalid".
// It never echoes arbitrary store text.
func (m *SDKMeta) FormatLabel() string {
	if m.FormatUnsupported && m.Format <= 0 {
		return "invalid"
	}

	return strconv.Itoa(m.EffectiveFormat())
}

// Serves reports whether the kind serves any segment at all.
func (s *StoreCapabilities) Serves() bool {
	return s.Provider != nil || s.Source != nil || s.Versioner != nil
}

// SupportsMode reports whether store can serve the mode: a [Provider] serves lookup, a [SnapshotSource] serves
// snapshot. An empty mode is snapshot.
func SupportsMode(store *StoreCapabilities, mode Mode) bool {
	switch mode.Effective() {
	case ModeLookup:
		return store.Provider != nil
	case ModeSnapshot:
		return store.Source != nil
	}

	return false
}

// RequireMode returns nil when store can serve the mode, else an error that wraps [ErrUnsupportedMode] and names the
// segment, the mode and the kind of the store (for example "redis").
func RequireMode(segmentName string, mode Mode, kind string, store *StoreCapabilities) error {
	if SupportsMode(store, mode) {
		return nil
	}

	return fmt.Errorf("%w: segment %q: mode %q, store %q", ErrUnsupportedMode, segmentName, mode.Effective(), kind)
}

// RequireVersioner returns nil when store can tell versions (a segment with a version key needs one), else an error
// that wraps [ErrUnsupportedMode].
func RequireVersioner(segmentName, kind string, store *StoreCapabilities) error {
	if store.Versioner != nil {
		return nil
	}

	return fmt.Errorf("%w: segment %q: a version key needs a store that can tell versions, store %q",
		ErrUnsupportedMode, segmentName, kind)
}

// IsStoreAnswered reports whether err, or an error that it wraps, says that the store answered with an error about one
// set: the store itself works. An error says so with a method StoreAnswered() bool that returns true; the failure
// classes of the stores that the relay serves for a key of the wrong type or a reply of the wrong shape do.
func IsStoreAnswered(err error) bool {
	answered, ok := errors.AsType[interface {
		error
		StoreAnswered() bool
	}](err)

	return ok && answered.StoreAnswered()
}

// ReadScan runs read, one whole read of the members of a segment, and runs it again while it fails with
// [ErrScanInterrupted], at most [MaxScanRestarts] more times and not after ctx ends. Each run of read starts with
// nothing: no member of an earlier run is kept. It returns the error of the last run.
func ReadScan(ctx context.Context, read func() error) error {
	err := read()
	for range MaxScanRestarts {
		if !errors.Is(err, ErrScanInterrupted) || ctx.Err() != nil {
			break
		}

		err = read()
	}

	return err
}
