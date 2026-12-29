package segments

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/segseam"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/buildinfo"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The bounds of a writer.
const (
	// DefaultBatchSize is the members of one command.
	DefaultBatchSize = 1000
	// DefaultConcurrency is how many batches of a streamed call run at once.
	DefaultConcurrency = 4
	// DefaultPipeline is how many commands go out in one round trip.
	DefaultPipeline = 16
	// DefaultSwapShare is the share of changed ids from which a snapshot set is replaced whole: half.
	DefaultSwapShare = 0.5
	// DefaultMaxIDBytes is the longest normalized id accepted when [WithMaxIDBytes] is not set or is 0: 512 bytes,
	// matching the relay default.
	DefaultMaxIDBytes = resolver.DefaultMaxIDBytes
	// DefaultLockTTL is the life of the lock of a writer: one minute. A keeper renews it every third of its life
	// while a call works, whatever blocks (a slow input, a long scan), so the life only bounds how long a writer that
	// died holds the segment.
	DefaultLockTTL = segmentadmin.DefaultLockTTL
)

const modulePath = "github.com/blackbirdworks/semaphore"

const (
	// maxBatchSize is the most members of one command (the bound of [WithBatchSize]).
	maxBatchSize = 100_000
	// maxConcurrency is the most batches of a streamed call that run at once (the bound of [WithConcurrency]).
	maxConcurrency = 256
	// unsetConcurrency marks a writer whose caller did not call WithConcurrency.
	unsetConcurrency = -1
	// maxPipeline is the most commands of one round trip (the bound of [WithPipeline]).
	maxPipeline = 1024
	// finishTimeout bounds the steps that run once the members are changed, on a context of their own.
	finishTimeout = 10 * time.Second
	// countTimeout bounds the count of the members for the metadata, and metaReserve is what of [finishTimeout] the
	// count leaves to the metadata write (the defaults of [WithCountBudget]).
	countTimeout = 3 * time.Second
	metaReserve  = 4 * time.Second
	tries        = 3
	retryDelay   = 100 * time.Millisecond
	tokenBytes   = 16
	versionBytes = 8
	// epochBytes is the size of the random identity that a new metadata record gets (see [Report.MetaEpoch]).
	epochBytes = 16
)

const (
	// PathBatched is a check, then a write of what differs, batch by batch, in place.
	PathBatched Path = "batched"
	// PathSwap is a load into a fresh key of the run, then one atomic swap.
	PathSwap Path = "swap"
)

// kindImport names the import keys of a segment in an error.
const kindImport = "import key"

var (
	// ErrWriterRunning is returned when another writer of the segment holds its lock. A lock that a dead writer left
	// expires by itself.
	ErrWriterRunning = errors.New(
		"segments: another writer of this segment is running (a dead writer's lock expires by its ttl)",
	)
	// ErrLockLost is returned when the lock of the writer was taken by another while it wrote: the rest was not
	// written.
	ErrLockLost = errors.New("segments: the lock of the segment is held by another writer: the rest was not written")
	// ErrEmptyInput is returned for a list without a valid member, unless [WithAllowEmpty] is given: applying it
	// would empty the segment.
	ErrEmptyInput = segmentadmin.ErrEmptyInput
	// ErrReadOnly is returned, wrapped, by a call whose store refused to write because the endpoint is read-only (a
	// replica, or the secondary region of a global datastore). Nothing was written; a repeat fails the same way. Point
	// the writer at the endpoint of the primary. The error also matches [ErrStore].
	ErrReadOnly = segmentadmin.ErrReadOnly
	// ErrNoPermission is returned, wrapped, by a call whose store refused a command because the ACL of the writer user
	// does not allow it (NOPERM). The text of the error is the server's and names the command. A repeat fails the same
	// way: add the command to the user (see the writer ACL in the user guide). The error also matches [ErrStore].
	ErrNoPermission = segmentadmin.ErrNoPermission
	// ErrStore is returned, wrapped, by a call whose store command failed. The error names the command, never a key or
	// an id.
	ErrStore = segmentadmin.ErrStore
	// ErrPartial is returned when a change was applied only in part (the connection broke, the context ended). The
	// call then tries to tell the relays (a snapshot segment with a version key) and to write the metadata; when a
	// step fails too, the error also matches [ErrNotAnnounced] or [ErrMetaNotWritten]. The same call again finishes
	// the work, except [Diff.Apply]: its plan is stale after a partial write, so compute a new [Diff] and apply that.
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
	// ErrMetaKeyType is returned when the key of the metadata of a segment holds a value that is not a hash. The
	// writer cannot repair it without destroying that value, so it writes nothing (not the metadata, not the version
	// key) and every call returns this error until an operator removes the key by hand. It does not match
	// [ErrMetaNotWritten]: a retry loop must not repeat it.
	ErrMetaKeyType = errors.New("segments: the key of the segment metadata holds a value that is not a hash")
	// ErrNotMarked is returned when the mark could not be set: nothing was written.
	ErrNotMarked = errors.New("segments: the pending mark was not set: nothing was written")
	// ErrKeyOverlap is returned by [New] for two segments whose keys can meet.
	ErrKeyOverlap = segmentadmin.ErrKeyOverlap
	// ErrBadOptions is returned for an option out of its bounds.
	ErrBadOptions = segmentadmin.ErrBadOptions
	// ErrIDTooLong is returned by [Writer.SetStream] (on the set layout), [Writer.Remove], [Writer.RemoveFrom],
	// [Writer.RemoveStream] and [Writer.Contains] when given an id whose normalized length exceeds the writer's
	// [WithMaxIDBytes] limit.
	ErrIDTooLong = errors.New("segments: id exceeds the WithMaxIDBytes limit")
)

// Kept counts stored members that the writer left untouched without comparing them against the input.
type Kept struct {
	// TooLong counts stored members longer than the writer's [WithMaxIDBytes] limit, which [Writer.Set] leaves in
	// place rather than removing as stale.
	TooLong int64
}

// Report is what a call did. It holds counts only, never a member. A call that is refused before it touched the store
// (an unknown segment, a bad option) returns a nil Report; every other call returns its Report with its error, with
// what was done until then.
type Report struct {
	// Announced is the value that the call wrote to the version key (empty when it wrote none).
	Announced string
	// MetaEpoch is the identity of the metadata record that MetaWritten (or, for a call that wrote none, MetaSeen)
	// names: a random id that the first write of the record sets and no later write changes, so a record that was lost
	// and created again has another one. A caller that records something about the state it looked at (the CLI keeps a
	// stamp of the source it imported) keeps the epoch with the version. Empty when the call saw no record, or could
	// not read the epoch after its write.
	MetaEpoch string
	// Path is the way that a streamed call wrote; empty for the other calls.
	Path       Path
	Rejected   Rejections
	Kept       Kept
	Read       int64
	Accepted   int64
	Added      int64
	Removed    int64
	Unchanged  int64
	Duplicates int64
	Writes     int64
	// Batches, Missing and Failed are the totals of a streamed call ([Writer.CheckStream], [Writer.AddStream],
	// [Writer.RemoveStream]): the batches that ran, the ids that were not members, and the batches that failed.
	Batches int64
	Present int64
	Missing int64
	Failed  int64
	// MetaWritten is the version of the metadata that the call wrote: zero when it wrote none.
	MetaWritten int64
	// MetaSeen is the version of the metadata that [Writer.Set], [Writer.SetFrom] and [Diff.Apply] read under the
	// lock before they read the store ([Writer.Add], [Writer.Remove], their From forms, [Writer.Diff] and a dry run
	// do not read it and leave it zero): zero when the segment has no record. A call that wrote nothing has no
	// MetaWritten of its own; a caller that records something about the state it looked at (a fingerprint of its
	// input) conditions the write on this version, so that a change by another writer since the look refuses the
	// record.
	MetaSeen int64
	Swapped  bool
	DryRun   bool
}

// Path is the way that a streamed call wrote, which the SDK picks from the definition of the segment.
type Path string

// config is what the options of [New] set.
type config struct {
	prefix      string
	normalize   Normalization
	writer      string
	maxID       int
	batch       int
	pipeline    int
	concurrency int
	lockTTL     time.Duration
	swapShare   float64
	// countBound and countReserve are what [WithCountBudget] sets.
	countBound   time.Duration
	countReserve time.Duration
}

// Option changes a [Writer].
type Option func(*config)

// CallOption changes one call of a [Writer].
type CallOption func(*callConfig)

type callConfig struct {
	beforeWrite func(ctx context.Context) error
	onBatch     func(BatchResult)
	allowEmpty  bool
	dryRun      bool
}

// segment is a definition with what is derived from it.
type segment struct {
	metaKey    string
	versionKey string
	mode       Mode
	runKeys    segmentadmin.RunKeys
	used       []usedKey
	ref        store.Ref
}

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
	// counting holds the name of each segment whose count of the members has not returned.
	counting sync.Map
	cfg      config
}

// WithKeyPrefix sets the key prefix of the connection of the relay (the default is the one of the relay), from which
// the default key and the metadata key of a segment are made.
func WithKeyPrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

// WithNormalize sets how ids are normalised before they are written and looked up: the same as the resolver of the
// relay, because the relay looks an id up as it normalises it. The default is none.
func WithNormalize(norm Normalization) Option { return func(c *config) { c.normalize = norm } }

// WithMaxIDBytes sets the longest normalized id: a longer one is rejected, as the relay would not look it up. Zero
// uses [DefaultMaxIDBytes] (512 bytes, matching the relay default).
func WithMaxIDBytes(limit int) Option { return func(c *config) { c.maxID = limit } }

// WithBatchSize sets the members of one command, 1 to 100000 (default [DefaultBatchSize]).
func WithBatchSize(size int) Option { return func(c *config) { c.batch = size } }

// WithConcurrency sets how many batches of a streamed call ([Writer.CheckStream], [Writer.AddStream],
// [Writer.RemoveStream], [Writer.AddFrom], [Writer.RemoveFrom]) run at once, 1 to 256 (default [DefaultConcurrency], or
// what the store asks for: 1 for DynamoDB); 1 runs them one after the other. A streamed call holds at most
// [WithBatchSize] times (concurrency plus one) members of its input in memory at a time: one batch for each worker and
// the one that the reader is filling.
func WithConcurrency(workers int) Option { return func(c *config) { c.concurrency = workers } }

// WithPipeline sets how many commands go out in one round trip, 1 to 1024 (default [DefaultPipeline]).
func WithPipeline(commands int) Option { return func(c *config) { c.pipeline = commands } }

// WithLockTTL sets the life of the lock of a writer, renewed by every batch and during long reads (default
// [DefaultLockTTL], one minute). A writer that dies holds the segment this long. With a store that has no server time
// (DynamoDB) the writers of a segment need clocks that agree within a few seconds.
func WithLockTTL(ttl time.Duration) Option { return func(c *config) { c.lockTTL = ttl } }

// WithSwapShare sets the share of changed ids from which a snapshot set is replaced whole, 0 to 1; zero never
// replaces (default [DefaultSwapShare]). The share is the ids to add and to remove, of every id of the store and of
// the list.
func WithSwapShare(share float64) Option { return func(c *config) { c.swapShare = share } }

// WithCountBudget sets the time of the count of the members that goes into the metadata. The count takes at most
// bound (default 3 s, more than zero), and ends reserve (default 4 s, zero or more) before the 10 s of the steps that
// follow a change are over, so that the metadata write keeps that time. A count that does not end in time is left
// out of the metadata, also when the store ignores the context (the call does not wait for it).
func WithCountBudget(bound, reserve time.Duration) Option {
	return func(c *config) { c.countBound, c.countReserve = bound, reserve }
}

// WithAllowEmpty lets an empty list empty the segment.
func WithAllowEmpty() CallOption { return func(c *callConfig) { c.allowEmpty = true } }

// WithDryRun reads, plans and writes nothing: the report says what would change.
func WithDryRun() CallOption { return func(c *callConfig) { c.dryRun = true } }

// WithOnBatch makes a streamed call ([Writer.CheckStream], [Writer.AddStream], [Writer.RemoveStream]) hand the result
// of each batch to fn as the batch ends. Under concurrency the results arrive out of order (see [BatchResult.Index]),
// but fn is never called by two batches at once, so it needs no lock of its own. A slow fn holds back the workers that
// wait to report.
func WithOnBatch(fn func(BatchResult)) CallOption { return func(c *callConfig) { c.onBatch = fn } }

// unreadable is the error of a read of the metadata that failed: [ErrUnsupportedFormat] when the record carries a
// format this writer does not support, [ErrMetaKeyType] when the key holds a value that is not a hash (it names the
// key, which is configuration and no secret), else [ErrMetaUnreadable] with the cause kept.
func (seg *segment) unreadable(what string, err error) error {
	if errors.Is(err, ErrUnsupportedFormat) {
		return fmt.Errorf("segment %s: %w", seg.ref.Name, err)
	}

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

// markFailure is the cause of a pending mark that could not be set: [ErrMetaKeyType] when the key holds a value that
// is not a hash, else the error itself with what failed.
func (seg *segment) markFailure(err error) error {
	if errors.Is(err, segmentadmin.ErrWrongType) {
		return seg.unreadable("set the pending mark", err)
	}

	return err
}

// New returns a writer of the segments, over a store adapter.
//
// Errors: [ErrBadDefinition], [ErrKeyOverlap], [ErrBadOptions].
func New(backend Store, defs []Definition, opts ...Option) (*Writer, error) {
	cfg := config{
		swapShare: DefaultSwapShare, batch: DefaultBatchSize, pipeline: DefaultPipeline,
		concurrency: unsetConcurrency, lockTTL: DefaultLockTTL, maxID: DefaultMaxIDBytes,
		writer: sdkVersion(), countBound: countTimeout, countReserve: metaReserve,
	}

	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if cfg.maxID == 0 {
		cfg.maxID = DefaultMaxIDBytes
	}

	if cfg.concurrency == unsetConcurrency {
		cfg.concurrency = DefaultConcurrency

		if backend != nil && backend.Concurrency() > 0 {
			cfg.concurrency = backend.Concurrency()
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

		def.setDefaults()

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
	case cfg.batch < 1 || cfg.batch > maxBatchSize:
		return fmt.Errorf("%w: batch size must be 1 to %d", ErrBadOptions, maxBatchSize)
	case cfg.pipeline < 1 || cfg.pipeline > maxPipeline:
		return fmt.Errorf("%w: pipeline must be 1 to %d", ErrBadOptions, maxPipeline)
	case cfg.concurrency < 1 || cfg.concurrency > maxConcurrency:
		return fmt.Errorf("%w: concurrency must be 1 to %d", ErrBadOptions, maxConcurrency)
	case cfg.swapShare < 0 || cfg.swapShare > 1:
		return fmt.Errorf("%w: swap share must be 0 to 1", ErrBadOptions)
	case cfg.maxID < 0:
		return fmt.Errorf("%w: max id bytes must not be negative", ErrBadOptions)
	}

	switch cfg.normalize {
	case "", NormalizeNone, NormalizeTrimLower:
	default:
		return fmt.Errorf("%w: normalize must be none or trimLower", ErrBadOptions)
	}

	return cfg.checkTimes()
}

// checkTimes checks the options that are durations.
func (cfg *config) checkTimes() error {
	switch {
	case cfg.lockTTL < time.Second:
		return fmt.Errorf("%w: lock ttl must be a second or more", ErrBadOptions)
	case cfg.countBound <= 0 || cfg.countReserve < 0:
		return fmt.Errorf("%w: count bound must be more than zero and reserve must not be negative", ErrBadOptions)
	}

	return nil
}

// NewFromDocument returns a writer of the dynamic segments of a segments document that are on a connection (see
// [DefinitionsOf]): connection is the name of the connection that the store belongs to. A call for a segment of
// another connection is [ErrUnknownSegment]. The connection may be empty when the document uses only one.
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
	layout, mode := def.Layout, def.Mode // withDefaults has filled both

	key := def.Key
	if key == "" {
		key = redisproto.DefaultKey(w.cfg.prefix, def.Name, layout)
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
// refusal by the lock, by a read-only endpoint (which does not become writable in a moment), by the ACL of the
// user, or by an unsupported metadata format.
func answered(err error) bool {
	return errors.Is(err, store.ErrLockNotHeld) || errors.Is(err, ErrReadOnly) ||
		errors.Is(err, ErrNoPermission) || errors.Is(err, ErrUnsupportedFormat)
}

func sdkVersion() string {
	info := buildinfo.Read()
	if info == nil {
		return buildinfo.DevVersion
	}

	if info.Main.Path == modulePath && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}

	for _, dep := range info.Deps {
		if dep.Path != modulePath {
			continue
		}

		mod := dep
		if dep.Replace != nil {
			mod = dep.Replace
		}

		if mod.Version != "" && mod.Version != "(devel)" {
			return mod.Version
		}
	}

	return buildinfo.DevVersion
}

// retry runs a step whose reply may be lost up to three times, with a pause between the tries.
func retry(ctx context.Context, step func() error) error {
	var err error

	for try := range tries {
		err = step()
		if err == nil || ctx.Err() != nil || try == tries-1 || answered(err) {
			return err
		}

		if segseam.Wait(ctx, retryDelay<<try) != nil {
			return err
		}
	}

	return err
}

// stamp is the time of a change, for the version key.
func stamp() string { return clock.Now().UTC().Format(time.RFC3339Nano) }
