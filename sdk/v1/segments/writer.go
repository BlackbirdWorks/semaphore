package segments

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var (
	// ErrWriterRunning is returned when another writer of the segment holds its lock. A lock that a dead writer left
	// expires by itself.
	ErrWriterRunning = errors.New(
		"segments: another writer of this segment is running (a dead writer's lock expires by its ttl)",
	)
	// ErrLockLost is returned when the lock of the writer was taken by another while it wrote: the rest was not written.
	ErrLockLost = errors.New("segments: the lock of the segment is held by another writer: the rest was not written")
	// ErrEmptyInput is returned for a list without a valid member, unless [WithAllowEmpty] is given: applying it
	// would empty the segment.
	ErrEmptyInput = segmentadmin.ErrEmptyInput
	// ErrReadOnly is returned, wrapped, by a call whose store refused to write because the endpoint is read-only (a
	// replica, or the secondary region of a global datastore). Nothing was written; a repeat fails the same way. Point
	// the writer at the endpoint of the primary. The error also matches [ErrStore].
	ErrReadOnly = segmentadmin.ErrReadOnly
	// ErrStore is returned, wrapped, by a call whose store command failed. The error names the command, never a key or
	// an id.
	ErrStore = segmentadmin.ErrStore
	// ErrPartial is returned when a change was applied only in part (the connection broke, the context ended). The
	// call then tries to tell the relays (a snapshot segment with a version key) and to write the metadata; when a step
	// fails too, the error also matches [ErrNotAnnounced] or [ErrMetaNotWritten]. The same call again finishes the work.
	ErrPartial = segmentadmin.ErrPartial
	// ErrNotAnnounced is returned when the members were changed and the version key could not be written: call
	// [Writer.Bump].
	ErrNotAnnounced = errors.New("segments: the members were changed, but the version key was not written: call Bump")
	// ErrMetaNotWritten is returned when the members were changed (or may be) and the metadata, which is the signal,
	// was not written: the same call again applies what is missing and records it; [Writer.Bump] records a change that
	// was applied. A failed read of the metadata is [ErrMetaUnreadable], not this.
	ErrMetaNotWritten = errors.New(
		"segments: the metadata was not written: repeat the call, or call Bump to record a change that was applied")
	// ErrMetaUnreadable is returned when a read of the metadata record failed, so that the call could not tell what
	// the record says (the pending mark, the version). The call writes nothing after a failed read, neither the
	// metadata nor the version key; the members were changed only when the error also matches [ErrPartial], or when
	// the call is [Writer.Record] (the change was made by the caller). A failure of the store is usually transient:
	// repeat the call. A wrapped [ErrBadMeta] is not cured by repeating (the record is damaged): call [Writer.Bump],
	// which rewrites the record in one step and sends one signal.
	ErrMetaUnreadable = errors.New(
		"segments: the metadata could not be read: nothing was written after the failed read",
	)
	// ErrMetaKeyType is returned when the key of the metadata of a segment holds a value that is not a hash. The writer
	// cannot repair it without destroying that value, so it writes nothing (not the metadata, not the version key) and
	// every call returns this error until an operator removes the key by hand. It does not match [ErrMetaNotWritten]:
	// a retry loop must not repeat it.
	ErrMetaKeyType = errors.New("segments: the key of the segment metadata holds a value that is not a hash")
	// ErrNotMarked is returned by [Writer.MarkPending] when the mark could not be set: nothing was written.
	ErrNotMarked = errors.New("segments: the pending mark was not set: nothing was written")
	// ErrNoPendingMark is returned by [Writer.Record] and [Writer.Unmark] for the zero [PendingMark]: the mark must be
	// the one that [Writer.MarkPending] returned.
	ErrNoPendingMark = errors.New("segments: no pending mark: pass the mark that MarkPending returned")
	// ErrKeyOverlap is returned by [New] for two segments whose keys can meet.
	ErrKeyOverlap = segmentadmin.ErrKeyOverlap
	// ErrBadOptions is returned for an option out of its bounds.
	ErrBadOptions = segmentadmin.ErrBadOptions
)

// The bounds of a writer.
const (
	// DefaultBatchSize is the members of one command.
	DefaultBatchSize = 1000
	// MaxBatchSize is the most members of one command.
	MaxBatchSize = 100_000
	// DefaultPipeline is how many commands go out in one round trip.
	DefaultPipeline = 16
	// MaxPipeline is the most commands of one round trip.
	MaxPipeline = 1024
	// DefaultSwapShare is the share of changed ids from which a snapshot set is replaced whole: half.
	DefaultSwapShare = 0.5
	// DefaultLockTTL is the life of the lock of a writer: one minute. A keeper renews it every third of its life
	// while a call works, whatever blocks (a slow input, a long scan), so the life only bounds how long a writer that
	// died holds the segment.
	DefaultLockTTL = segmentadmin.DefaultLockTTL

	// finishTimeout bounds the steps that run once the members are changed, on a context of their own.

	finishTimeout = 10 * time.Second
	tries         = 3
	retryDelay    = 100 * time.Millisecond
	tokenBytes    = 16
	versionBytes  = 8
)

// Report is what a change did. It holds counts only, never a member.
type Report struct {
	Version     string
	Rejected    segmentadmin.Rejections
	Read        int64
	Accepted    int64
	Added       int64
	Removed     int64
	Unchanged   int64
	Duplicates  int64
	Writes      int64
	MetaVersion int64
	// ObservedVersion is the version of the metadata that [Writer.Set] and [Writer.SetFrom] read under the lock before
	// they read the store: zero when the segment has no record. A call that wrote nothing has no MetaVersion of its own;
	// a caller that records something about the state it looked at (a fingerprint of its input) conditions the write on
	// this version, so that a change by another writer since the look refuses the record.
	ObservedVersion int64
	Swapped         bool
	DryRun          bool
	// Adopted tells that a record ([Writer.Record]) found the pending mark of another writer in place of its own, and
	// ended it: the members that the record covers may then include that writer's change, so a caller that stamps a
	// source fingerprint on the record must not.
	Adopted bool
}

// config is what the options of [New] set.
type config struct {
	wait      func(ctx context.Context, delay time.Duration) error
	ticker    segmentadmin.Ticker
	prefix    string
	normalize resolver.Normalization
	maxID     int
	batch     int
	pipeline  int
	lockTTL   time.Duration
	swapShare float64
}

// Option changes a [Writer].
type Option func(*config)

// WithKeyPrefix sets the key prefix of the connection of the relay (the default is the one of the relay), from which
// the default key and the metadata key of a segment are made.
func WithKeyPrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

// WithNormalize sets how ids are normalised before they are written and looked up: the same as the resolver of the
// relay, because the relay looks an id up as it normalises it. The default is none.
func WithNormalize(norm resolver.Normalization) Option { return func(c *config) { c.normalize = norm } }

// WithMaxIDBytes sets the longest id: a longer one is rejected, as the relay would not look it up. Zero means no
// bound.
func WithMaxIDBytes(limit int) Option { return func(c *config) { c.maxID = limit } }

// WithBatchSize sets the members of one command (default [DefaultBatchSize]).
func WithBatchSize(size int) Option { return func(c *config) { c.batch = size } }

// WithPipeline sets how many commands go out in one round trip (default [DefaultPipeline]).
func WithPipeline(commands int) Option { return func(c *config) { c.pipeline = commands } }

// WithLockTTL sets the life of the lock of a writer, renewed by every batch and during long reads (default
// [DefaultLockTTL], one minute). A writer that dies holds the segment this long. With a store that has no server time
// (DynamoDB) the writers of a segment need clocks that agree within a few seconds.
func WithLockTTL(ttl time.Duration) Option { return func(c *config) { c.lockTTL = ttl } }

// WithSwapShare sets the share of changed ids from which a snapshot set is replaced whole, 0 to 1; zero never
// replaces (default [DefaultSwapShare]). The share is the ids to add and to remove, of every id of the store and of
// the list.
func WithSwapShare(share float64) Option { return func(c *config) { c.swapShare = share } }

// WithWait sets the pause between the tries of a step whose reply may have been lost (default a timer). A test passes
// one that returns at once.
func WithWait(wait func(ctx context.Context, delay time.Duration) error) Option {
	return func(c *config) { c.wait = wait }
}

// WithTicker sets the ticks of the renewal of the lock (default a timer: every third of the life of the lock). A test
// passes one that it drives.
func WithTicker(ticker func(interval time.Duration) (<-chan time.Time, func())) Option {
	return func(c *config) { c.ticker = ticker }
}

// CallOption changes one call of a [Writer].
type CallOption func(*callConfig)

type callConfig struct {
	beforeWrite func(ctx context.Context) error
	allowEmpty  bool
	dryRun      bool
}

// WithBeforeWrite sets a step that [Writer.Set] and [Writer.SetFrom] run once, under the lock, after the whole input
// was read and accepted and before the first write of the call. A dry run runs none, and neither does a call whose
// input equals the members: it writes none. The step is how a caller keeps a record of its own (the fingerprint of the
// source that the members came from) from outliving a change that is about to be made, without touching it when the
// input cannot be read: an error of the step ends the call with nothing written. [Writer.Add], [Writer.Remove] and
// their From forms ignore it.
func WithBeforeWrite(step func(ctx context.Context) error) CallOption {
	return func(c *callConfig) { c.beforeWrite = step }
}

// WithAllowEmpty lets an empty list empty the segment.
func WithAllowEmpty() CallOption { return func(c *callConfig) { c.allowEmpty = true } }

// WithDryRun reads, plans and writes nothing: the report says what would change.
func WithDryRun() CallOption { return func(c *callConfig) { c.dryRun = true } }

// segment is a definition with what is derived from it.
type segment struct {
	metaKey    string
	versionKey string
	mode       Mode
	runKeys    segmentadmin.RunKeys
	used       []usedKey
	ref        store.Ref
}

// unreadable is the error of a read of the metadata that failed: [ErrMetaKeyType] when the key holds a value that is
// not a hash (it names the key, which is configuration and no secret), else [ErrMetaUnreadable] with the cause kept.
func (seg *segment) unreadable(what string, err error) error {
	if errors.Is(err, segmentadmin.ErrWrongType) {
		return fmt.Errorf(
			"%w: %s: nothing was written: remove the key by hand (check what it holds first), then call Bump: %w",
			ErrMetaKeyType,
			seg.metaKey,
			err,
		)
	}

	return fmt.Errorf("%w: %s: %w", ErrMetaUnreadable, what, err)
}

// markFailure is the cause of a pending mark that could not be set: [ErrMetaKeyType] when the key holds a value that is
// not a hash, else the error itself with what failed.
func (seg *segment) markFailure(err error) error {
	if errors.Is(err, segmentadmin.ErrWrongType) {
		return seg.unreadable("set the pending mark", err)
	}

	return err
}

// kindImport names the import keys of a segment in an error.
const kindImport = "import key"

// usedKey is a key that a segment uses, with what it is for.
type usedKey struct {
	kind   string
	key    string
	prefix bool
}

// Writer reads and writes the members of the segments it was made with. It is safe for concurrent use: two writes to
// one segment are two writers, and the second one is refused while the first runs.
type Writer struct {
	store    Store
	segments map[string]*segment
	cfg      config
}

// New returns a writer of the segments, over a store adapter.
func New(backend Store, defs []Definition, opts ...Option) (*Writer, error) {
	cfg := config{
		swapShare: DefaultSwapShare, batch: DefaultBatchSize, pipeline: DefaultPipeline, lockTTL: DefaultLockTTL,
		wait: ctxwait.Sleep,
	}

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	err := cfg.check()
	if err != nil {
		return nil, err
	}

	writer := &Writer{
		store:    backend,
		cfg:      cfg,
		segments: make(map[string]*segment, len(defs)),
	}

	for i := range defs {
		def := defs[i]

		err = def.check()
		if err != nil {
			return nil, err
		}

		if _, dup := writer.segments[def.Name]; dup {
			return nil, fmt.Errorf("%w: %s is defined twice", ErrBadDefinition, def.Name)
		}

		var seg *segment

		seg, err = writer.segmentOf(&def)
		if err != nil {
			return nil, err
		}

		err = writer.checkOverlap(seg)
		if err != nil {
			return nil, err
		}

		writer.segments[def.Name] = seg
	}

	return writer, nil
}

func (cfg *config) check() error {
	switch {
	case cfg.batch < 1 || cfg.batch > MaxBatchSize:
		return fmt.Errorf("%w: batch size must be 1 to %d", ErrBadOptions, MaxBatchSize)
	case cfg.pipeline < 1 || cfg.pipeline > MaxPipeline:
		return fmt.Errorf("%w: pipeline must be 1 to %d", ErrBadOptions, MaxPipeline)
	case cfg.swapShare < 0 || cfg.swapShare > 1:
		return fmt.Errorf("%w: swap share must be 0 to 1", ErrBadOptions)
	case cfg.lockTTL < time.Second:
		return fmt.Errorf("%w: lock ttl must be a second or more", ErrBadOptions)
	case cfg.maxID < 0:
		return fmt.Errorf("%w: max id bytes must not be negative", ErrBadOptions)
	}

	switch cfg.normalize {
	case "", resolver.NormalizeNone, resolver.NormalizeTrimLower:
	default:
		return fmt.Errorf("%w: normalize must be none or trimLower", ErrBadOptions)
	}

	return nil
}

// NewFromDocument returns a writer of the dynamic segments of a segments document that are on a connection (see
// [DefinitionsOf]): connection is the name of the connection that the store belongs to. A call for a segment of another
// connection is [ErrUnknownSegment]. The connection may be empty when the document uses only one.
func NewFromDocument(
	backend Store, doc *flagspec.SegmentsDocument, connection string, opts ...Option,
) (*Writer, error) {
	defs, err := DefinitionsOf(doc, connection)
	if err != nil {
		return nil, err
	}

	return New(backend, defs, opts...)
}

func (w *Writer) segmentOf(def *Definition) (*segment, error) {
	layout := def.Layout
	if layout == "" {
		layout = LayoutSet
	}

	mode := def.Mode
	if mode == "" {
		mode = ModeSnapshot
	}

	key := def.Key
	if key == "" {
		key = redisproto.DefaultKey(w.cfg.prefix, def.Name, redisproto.Layout(layout))
	}

	metaKey := redisproto.MetaKey(w.cfg.prefix, def.Name)

	keys, err := segmentadmin.ImportKeys(key, "")
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrBadDefinition, def.Name, err)
	}

	reserved := []string{metaKey, keys.Lock, keys.Last, keys.Committed, keys.Source}
	if def.VersionKey != "" {
		reserved = append(reserved, def.VersionKey)
	}

	memberKind := "member key"
	if layout == LayoutKeys {
		memberKind = "member key prefix"
	}

	used := []usedKey{
		{kind: memberKind, key: key, prefix: layout == LayoutKeys},
		{kind: "lock key", key: keys.Lock}, {kind: kindImport, key: keys.Last},
		{kind: kindImport, key: keys.Committed}, {kind: kindImport, key: keys.Source},
		{kind: "metadata key", key: metaKey},
	}
	if def.VersionKey != "" {
		used = append(used, usedKey{kind: "version key", key: def.VersionKey})
	}

	return &segment{
		ref:     store.Ref{Name: def.Name, Key: key, Layout: layout, Reserved: reserved},
		metaKey: metaKey, versionKey: def.VersionKey, mode: mode, runKeys: keys, used: used,
	}, nil
}

// checkOverlap refuses a segment that uses a key that another segment uses (or the same segment twice): its member key
// or prefix, its lock, import, metadata or version key. A key under the member key prefix of a keys layout segment
// counts as used by that prefix, but the control keys of the segment itself may lie under its own prefix: they are
// reserved. The error names the two segments and the kinds of key, never a member.
func (w *Writer) checkOverlap(seg *segment) error {
	for i, one := range seg.used {
		for _, two := range seg.used[i+1:] {
			if one.key == two.key {
				return overlap(seg, &one, seg, &two)
			}
		}
	}

	for _, other := range w.segments {
		for _, one := range seg.used {
			for _, two := range other.used {
				if one.key == two.key || one.prefix && strings.HasPrefix(two.key, one.key) ||
					two.prefix && strings.HasPrefix(one.key, two.key) {
					return overlap(seg, &one, other, &two)
				}
			}
		}
	}

	return nil
}

func overlap(first *segment, one *usedKey, second *segment, two *usedKey) error {
	return fmt.Errorf("%w: the %s of segment %s meets the %s of segment %s",
		ErrKeyOverlap, one.kind, first.ref.Name, two.kind, second.ref.Name)
}

// reservedMember tells whether a member of a keys layout segment would be one of the keys that the writer keeps next
// to the members (the lock, the import keys, the metadata, the version key).
func (seg *segment) reservedMember(id string) bool {
	if seg.ref.Layout != LayoutKeys {
		return false
	}

	key := seg.ref.Key + id

	return slices.Contains(seg.ref.Reserved, key) || seg.runKeys.Owns(key)
}

func (w *Writer) segment(name string) (*segment, error) {
	seg, ok := w.segments[name]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownSegment, name)
	}

	return seg, nil
}

// newToken is a random value for the lock.
func newToken(size int) (string, error) {
	raw := make([]byte, size)

	_, err := rand.Read(raw)
	if err != nil {
		return "", fmt.Errorf("make a random value: %w", err)
	}

	return hex.EncodeToString(raw), nil
}

// answered tells that the error is an answer, not a lost reply, so that sending the step again changes nothing: a
// refusal by the lock, or by a read-only endpoint (which does not become writable in a moment).
func answered(err error) bool {
	return errors.Is(err, store.ErrLockNotHeld) || errors.Is(err, ErrReadOnly)
}

// retry runs a step whose reply may be lost up to three times, with a pause between the tries.
func (w *Writer) retry(ctx context.Context, step func() error) error {
	var err error

	for try := range tries {
		err = step()
		if err == nil || ctx.Err() != nil || try == tries-1 || answered(err) {
			return err
		}

		if w.cfg.wait(ctx, retryDelay<<try) != nil {
			return err
		}
	}

	return err
}

// stamp is the time of a change, for the version key.
func stamp() string { return clock.Now().UTC().Format(time.RFC3339Nano) }
