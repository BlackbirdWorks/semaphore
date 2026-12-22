package flagruntime

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	// DefaultMaxInlinedSegmentIDs is the default most ids of a segment that is written into the rules of a flag.
	DefaultMaxInlinedSegmentIDs = 1000
	// DefaultMaxInlinedSegmentBytes is the default most bytes of the ids of a segment that is written into the rules.
	DefaultMaxInlinedSegmentBytes = 64 << 10
	// DefaultMaxInlinedFlagBytes is the default most bytes that the segments of one flag write into its rules, counted
	// as emitted in the rewritten rules, over all its rules and all the uses of its segments.
	DefaultMaxInlinedFlagBytes = 256 << 10
	// DefaultMaxInlinedFlagSetBytes is the default most bytes that the segments of all the flags of one flag set write
	// into their rules. It bounds what one flag set holds (the rewritten rules of its flags, in the running state and in
	// the answer that is served): 8 MiB is thirty flags of the default bound of a flag, or many more small ones.
	DefaultMaxInlinedFlagSetBytes = 8 << 20
)

// DefaultWithdrawnCap is the default size of the list of withdrawn flag sets in the status.
const DefaultWithdrawnCap = 256

// ParseEvent tells that an object was parsed. It is delivered to [BuilderOptions.OnParse].
type ParseEvent struct {
	// Name is the object name.
	Name string
	// Kind is the object kind.
	Kind string
	// Checksum is the checksum that was parsed.
	Checksum string
}

// Stats counts the work of one build.
type Stats struct {
	// Parsed is the number of objects parsed (flags objects and flag-set documents).
	Parsed int
	// Rebuilt is the number of flag sets that got a new pointer (new, changed or withdrawn).
	Rebuilt int
	// Reused is the number of flag sets carried over by pointer.
	Reused int
	// Encoded is the number of object and array variation values that were encoded: the ones of the flags that are new
	// or changed (a flag that did not change keeps the encodings it has).
	Encoded int
	// FlagsReused is the number of flags that a build took over from the running generation without decoding,
	// converting or validating them again, because their text did not change.
	FlagsReused int
	// ChecksReused is the number of flags whose format check a build took from the tree that the caller handed over
	// ([Object.Tree]): the caller made the check when it validated the flags, and the build does not read the flag a
	// second time for it.
	ChecksReused int
	// TreesTaken is the number of flags objects that were read from the tree that the caller handed over with the
	// object ([Object.Tree]) instead of being parsed from their bytes.
	TreesTaken int
}

// Built is the candidate of one [Builder.Build]. Nothing of the builder changes until [Builder.Commit].
type Built struct {
	// Runtime holds the maps, the generation and the status tree of the candidate. Snapshot, AdminKeys and
	// the reload fields of the status are the business of the caller.
	Runtime *Runtime
	next    *state
	flagSet map[string]*parsedFlags
	docSet  map[string]*parsedDoc
	// Rebuilt lists the flag sets with a new pointer, by name.
	Rebuilt []Rebuilt
	incF    []string
	decF    []string
	incD    []string
	decD    []string
	// SegmentRejections lists the segments objects whose content this build met and rejected, once each: a build that
	// finds the content it already rejected lists nothing.
	SegmentRejections []SegmentRejection
	// Stats counts the work of the build.
	Stats Stats
}

// BuilderOptions configure a [Builder].
type BuilderOptions struct {
	// SegmentStores tells what the connections of the bootstrap file can serve: a dynamic segment is checked against
	// it when its segments object is read. Nil means the connections are not known and are not checked.
	SegmentStores segmentruntime.Stores
	// Segments binds the served dynamic segments to the providers of the process. The zero value serves none: they
	// answer not a member, NOT_CONFIGURED.
	Segments *segmentruntime.Env
	// Inline bounds the segments that the configuration answer writes into the rules of a flag for an in-process
	// client (see [InlineLimits]). Nil, or a zero field, means the default.
	Inline *InlineLimits
	// OnParse is called once for every object that is parsed (not for an object served from the cache).
	OnParse func(ParseEvent)
	// Now returns the time of a build: when an object left the state ok. Nil means
	// [clock.Now], read once per build.
	Now func() time.Time
	// WithdrawnCap is the number of withdrawn flag-set names that the status keeps; the oldest are dropped.
	// Zero means [DefaultWithdrawnCap].
	WithdrawnCap int
	// MaxSteps is the work that the format check of a flags object may take, in nodes visited: an object that takes
	// more reports no unknown fields. Zero means [flagspec.DefaultMaxSteps]. It is not a setting of the relay. A tree
	// that the caller hands over with an object is checked with the limit it was read with: hand trees read with the
	// same limit.
	MaxSteps int
	// DisableInProcess skips in-process-only work (wide-number scans, snapshot member capture, and lazy segment
	// inlining).
	DisableInProcess bool
}

// Builder turns a [Content] into the candidate of a [Runtime], with structural sharing against the last
// committed build. It is not safe for concurrent use: the engine goroutine owns it.
type Builder struct {
	svc   *flagdef.Service
	cur   *state
	flags refCache[*parsedFlags]
	docs  refCache[*parsedDoc]
	opts  BuilderOptions
	// inline are the bounds of the segments written into the rules, with the defaults applied.
	inline InlineLimits
	// committedGeneration is the generation of the last candidate that was committed.
	committedGeneration uint64
}

// stage is the working state of one Build.
type stage struct {
	now     time.Time  // the clock at the start of the build: when an object left the state ok
	nowAt   clock.Mark // the elapsed-time mark of now, for the age of the state
	b       *Builder
	prev    *state
	objects map[string]*objState
	docs    map[string]*docState
	segs    map[string]*segState
	// byOrigin indexes the running flags objects by their origin, made when a new name first needs it.
	byOrigin map[uint64]*objState
	// segByOrigin is the same for the running segments objects.
	segByOrigin map[uint64]*segState
	// stamps are the modification times that the store reported, by object name: the date of a flag set is the newest
	// of the objects it is made of, so it is the same on every replica.
	stamps  map[string]time.Time
	built   *Built
	indexed *flagspec.Document
	changed []string // names of objects (any kind) whose state changed or that were removed
	chFlags []string // names of flags objects that changed or were removed
	chSegs  []string // names of segments objects that changed or were removed
	gen     uint64
	cloneO  bool
	cloneD  bool
	cloneS  bool
	segGood bool // a segments object became resolvable or stopped being so
	docsChg bool
}

// scanSums are the counts found by a scan, and whether it met a name that the running state does not have.
type scanSums struct {
	nFlags     int
	nDocs      int
	nSegs      int
	addedSegs  bool
	addedFlags bool
	addedDocs  bool
}

// NewBuilder returns a Builder that validates flags with svc, which the caller owns.
func NewBuilder(svc *flagdef.Service, opts BuilderOptions) *Builder {
	inline := InlineLimits{
		IDs: DefaultMaxInlinedSegmentIDs, Bytes: DefaultMaxInlinedSegmentBytes, FlagBytes: DefaultMaxInlinedFlagBytes,
		FlagSetBytes: DefaultMaxInlinedFlagSetBytes,
	}

	if given := opts.Inline; given != nil {
		inline.IDs = cmp.Or(max(given.IDs, 0), inline.IDs)
		inline.Bytes = cmp.Or(max(given.Bytes, 0), inline.Bytes)
		inline.FlagBytes = cmp.Or(max(given.FlagBytes, 0), inline.FlagBytes)
		inline.FlagSetBytes = cmp.Or(max(given.FlagSetBytes, 0), inline.FlagSetBytes)
	}

	if opts.WithdrawnCap <= 0 {
		opts.WithdrawnCap = DefaultWithdrawnCap
	}

	return &Builder{
		svc:    svc,
		cur:    emptyState(),
		flags:  newRefCache[*parsedFlags](),
		docs:   newRefCache[*parsedDoc](),
		opts:   opts,
		inline: inline,
	}
}

// CachedParses returns the number of parse results held (flags objects plus documents).
func (b *Builder) CachedParses() int { return b.flags.len() + b.docs.len() }

// Commit makes a candidate the base of the next build: the parse caches drop what the content no longer
// references, and the dynamic segments swap in the objects of the candidate (a cache of a changed segment starts
// empty, the others are kept). A candidate that was not stored must not be committed.
//
// The newest state wins: the engine builds and commits one generation at a time, in order, and a candidate of an older
// generation than the last one committed would put the running state back, so it is ignored.
func (b *Builder) Commit(built *Built) {
	if built.Runtime.Generation < b.committedGeneration {
		return
	}

	for _, seg := range built.next.segs {
		seg.binds.Commit()
	}

	b.committedGeneration = built.Runtime.Generation

	b.flags.apply(built.flagSet, built.incF, built.decF)
	b.docs.apply(built.docSet, built.incD, built.decD)
	b.cur = built.next
}

func (st *stage) putObj(name string, held *objState) {
	if !st.cloneO {
		st.objects = maps.Clone(st.objects)
		st.cloneO = true
	}

	st.objects[name] = held
}

func (st *stage) delObj(name string) {
	if !st.cloneO {
		st.objects = maps.Clone(st.objects)
		st.cloneO = true
	}

	delete(st.objects, name)
}

func (st *stage) putDoc(name string, held *docState) {
	if !st.cloneD {
		st.docs = maps.Clone(st.docs)
		st.cloneD = true
	}

	st.docs[name] = held
}

func (st *stage) delDoc(name string) {
	if !st.cloneD {
		st.docs = maps.Clone(st.docs)
		st.cloneD = true
	}

	delete(st.docs, name)
}

// Build computes the candidate for a content.
//
// Cost: the content is scanned once, O(objects), comparing checksums. Parsing is proportional to the objects whose
// checksum changed. A generation that changed only flags objects rebuilds only the flag sets that list them and
// copies the flag-set, status and key tables once (O(total flag sets) + O(total keys) map copies, no per-flag
// work). A generation that changed a flag-set document, or added or removed any object, also walks every entry
// of the documents (O(entries + keys)), reusing the flag sets that did not change by pointer. A no-op
// generation allocates a few small values only.
//
// The Runtime of the result has its key index. The [Engine] does not look at it (it routes with the keys it derives
// itself), so it builds the candidate without it.
func (b *Builder) Build(ctx context.Context, content *Content) (*Built, error) {
	built, err := b.buildUnindexed(ctx, content)
	if err != nil {
		return nil, err
	}

	built.Runtime.indexKeys()

	return built, nil
}

// buildUnindexed is [Builder.Build] without the key index of the Runtime.
func (b *Builder) buildUnindexed(ctx context.Context, content *Content) (*Built, error) {
	if content == nil {
		return nil, fmt.Errorf("%w: nil content", ErrInvalidContent)
	}

	stg := &stage{
		b:       b,
		prev:    b.cur,
		objects: b.cur.objects,
		docs:    b.cur.docs,
		segs:    b.cur.segs,
		gen:     content.Generation,
		now:     b.now(),
		nowAt:   clock.Start(),
		built:   &Built{flagSet: map[string]*parsedFlags{}, docSet: map[string]*parsedDoc{}},
	}

	stg.stamps = stampsOf(content)

	sums := stg.scan(ctx, content)

	// The set of names changed when a name was added or removed, whatever its kind. Names are compared exactly:
	// when no name of the content is new and the counts equal those of the running state, the sets are equal.
	namesChanged := sums.addedFlags || sums.nFlags != len(stg.prev.objects)
	if namesChanged || stg.namesChanged(&sums) {
		stg.removeGone(content)
	}

	// the names that segmentSources resolve to changed: the flag-set documents are validated again
	namesChanged = stg.segNamesChanged(namesChanged)

	if ctx.Err() != nil {
		return nil, fmt.Errorf("build: %w", ctx.Err())
	}

	full := !stg.prev.init || stg.docsChg || namesChanged

	// the version of the set of flags object names: documents are validated against one version
	namesVersion := stg.prev.namesVer
	if namesChanged {
		namesVersion++
	}

	var (
		next *state
		err  error
	)

	if full {
		next, err = stg.fullPass(ctx, namesVersion)
	} else {
		next, err = stg.incrementalPass(ctx)
	}

	if err != nil {
		return nil, err
	}

	stg.redate(next)

	err = stg.buildPublic(next)
	if err != nil {
		return nil, err
	}

	stg.finish(content, next, namesVersion)

	return stg.built, nil
}

// scan reads every object of the content once: it detects the changed ones and parses what is new.
func (st *stage) scan(ctx context.Context, content *Content) scanSums {
	var sums scanSums

	for name := range content.Objects {
		obj := content.Objects[name]

		switch obj.Kind {
		case KindFlags:
			sums.nFlags++

			prev, known := st.prev.objects[name]
			sums.addedFlags = sums.addedFlags || !known

			next := st.flagObject(ctx, name, &obj, prev)
			if next != prev {
				st.putObj(name, next)
				st.changed = append(st.changed, name)
				st.chFlags = append(st.chFlags, name)
			}
		case KindSegments:
			sums.nSegs++

			prev := st.prev.segs[name]
			sums.addedSegs = sums.addedSegs || prev == nil

			next := st.segObject(name, &obj, prev, st.segDonorOf(&obj, prev))

			if next != prev {
				st.putSeg(name, next)
				st.changed = append(st.changed, name)
				st.chSegs = append(st.chSegs, name)
				st.segGood = st.segGood || (prev != nil && prev.loaded) != next.loaded
			}
		case KindFlagSets:
			sums.nDocs++

			prev, known := st.prev.docs[name]
			sums.addedDocs = sums.addedDocs || !known

			next := st.docObject(name, &obj, prev)
			if next != prev {
				st.putDoc(name, next)
				st.changed = append(st.changed, name)
				st.docsChg = true
			}
		}
	}

	return sums
}

// removeGone drops the objects that the content no longer lists.
func (st *stage) removeGone(content *Content) {
	for name, os := range st.prev.objects {
		if o, ok := content.Objects[name]; !ok || o.Kind != KindFlags {
			st.delObj(name)
			st.changed = append(st.changed, name)
			st.chFlags = append(st.chFlags, name)
			st.release(os.refKey, false)
		}
	}

	for name, ss := range st.prev.segs {
		if o, ok := content.Objects[name]; !ok || o.Kind != KindSegments {
			st.delSeg(name)
			st.changed = append(st.changed, name)
			st.chSegs = append(st.chSegs, name)
			st.segGood = st.segGood || ss.loaded
		}
	}

	for name, ds := range st.prev.docs {
		if o, ok := content.Objects[name]; !ok || o.Kind != KindFlagSets {
			st.delDoc(name)
			st.changed = append(st.changed, name)
			st.docsChg = true
			st.release(ds.refKey, true)
		}
	}
}

func (st *stage) hold(key string, doc bool) {
	if key == "" {
		return
	}

	if doc {
		st.built.incD = append(st.built.incD, key)
	} else {
		st.built.incF = append(st.built.incF, key)
	}
}

func (st *stage) release(key string, doc bool) {
	if key == "" {
		return
	}

	if doc {
		st.built.decD = append(st.built.decD, key)
	} else {
		st.built.decF = append(st.built.decF, key)
	}
}

func (st *stage) lookupFlags(key string) (*parsedFlags, bool) {
	if v, ok := st.built.flagSet[key]; ok {
		return v, true
	}

	if entry := st.b.flags.lookup(key); entry != nil {
		return entry.value, true
	}

	return nil, false
}

func (st *stage) lookupDoc(key string) (*parsedDoc, bool) {
	if v, ok := st.built.docSet[key]; ok {
		return v, true
	}

	if entry := st.b.docs.lookup(key); entry != nil {
		return entry.value, true
	}

	return nil, false
}

func (st *stage) emit(name, kind, checksum string) {
	st.built.Stats.Parsed++

	if st.b.opts.OnParse != nil {
		st.b.opts.OnParse(ParseEvent{Name: name, Kind: kind, Checksum: checksum})
	}
}

// patchObjectStatus clones the object status table and applies the changes of the stage.
func (st *stage) objectStatus() map[string]*ObjectStatus {
	if len(st.changed) == 0 {
		return st.prev.objStatus
	}

	out := maps.Clone(st.prev.objStatus)

	for _, name := range st.changed {
		var status *ObjectStatus

		switch {
		case st.objects[name] != nil:
			status = st.objects[name].status
		case st.docs[name] != nil:
			status = st.docs[name].status
		case st.segs[name] != nil:
			status = st.segs[name].status
		default:
			delete(out, name)

			continue
		}

		out[name] = st.stampSince(status, st.prev.objStatus[name])
	}

	return out
}

// stampSince returns the status with the time the object left the state ok: the one it had when it was already not
// ok in the previous build, else the clock of this build. The shared status is never changed; an object that is ok
// keeps its status.
func (st *stage) stampSince(status, prev *ObjectStatus) *ObjectStatus {
	if status.State == ObjectOK {
		return status
	}

	since, sinceAt := st.now, st.nowAt
	if prev != nil && prev.State != ObjectOK && !prev.Since.IsZero() {
		since, sinceAt = prev.Since, prev.SinceAt
	}

	if status.Since.Equal(since) && status.SinceAt == sinceAt {
		return status
	}

	stamped := *status
	stamped.Since, stamped.SinceAt = since, sinceAt

	return &stamped
}

// finish completes the candidate: the state to commit, the runtime tables, the status and the counts.
func (st *stage) finish(content *Content, next *state, namesVersion uint64) {
	next.init = true
	next.stamps = st.stamps
	next.namesVer = namesVersion
	st.built.next = next
	st.built.Runtime = &Runtime{
		FlagSets:   next.flagSets,
		ByKey:      next.byKey,
		AdminKeys:  map[string]struct{}{},
		Generation: content.Generation,
		ConfigDate: content.CreatedAt,
		Public:     publicSet(next.public),
		Status: &Status{
			Public:     publicStatus(next.public),
			FlagSets:   next.setStatus,
			Objects:    next.objStatus,
			Entries:    next.entries,
			Withdrawn:  next.withdrawn,
			Generation: content.Generation,
		},
	}

	slices.SortFunc(st.built.Rebuilt, func(left, right Rebuilt) int { return cmp.Compare(left.Name, right.Name) })
	st.built.Stats.Rebuilt = len(st.built.Rebuilt)

	rebuiltLive := 0

	for i := range st.built.Rebuilt {
		if st.built.Rebuilt[i].New.State != StateWithdrawn {
			rebuiltLive++
		}
	}

	st.built.Stats.Reused = max(0, len(next.sets)-rebuiltLive)

	st.notePublicChange(next)
}

// now reads the clock of the builder.
func (b *Builder) now() time.Time {
	if b.opts.Now != nil {
		return b.opts.Now()
	}

	return clock.Now()
}

// namesChanged tells whether a flag-set document or a segments object was added or removed.
func (st *stage) namesChanged(sums *scanSums) bool {
	return sums.addedDocs || sums.nDocs != len(st.prev.docs) || sums.addedSegs || sums.nSegs != len(st.prev.segs)
}

// stampsOf are the modification times of the objects of a content that have one.
func stampsOf(content *Content) map[string]time.Time {
	stamps := map[string]time.Time{}

	for name := range content.Objects {
		if when := content.Objects[name].Modified; !when.IsZero() {
			stamps[name] = when
		}
	}

	return stamps
}

// dateOf is the date of a flag set: the newest modification time among its document and the objects it is made of.
// It is zero when the store reported none, and never the clock of this process.
func (st *stage) dateOf(spec *setSpec) time.Time {
	date := st.stamps[spec.doc]

	for _, name := range slices.Concat(spec.sources, spec.segSources) {
		if when := st.stamps[name]; when.After(date) {
			date = when
		}
	}

	return date
}

// redate gives the flag sets that were not rebuilt the date that the content says now. The date of a flag set is a
// function of the modification times of the objects it is made of, so a flag set whose objects were written again with
// the same bytes (a new time, the same checksum) keeps its flags and gets the new date, with no change to announce: the
// flags are the same pointers.
func (st *stage) redate(next *state) {
	if !st.prev.init || maps.EqualFunc(st.stamps, st.prev.stamps, time.Time.Equal) {
		return
	}

	rebuilt := make(map[string]struct{}, len(st.built.Rebuilt))
	for i := range st.built.Rebuilt {
		rebuilt[st.built.Rebuilt[i].Name] = struct{}{}
	}

	cloned := false

	for _, name := range slices.Sorted(maps.Keys(next.sets)) {
		held := next.sets[name]
		if _, done := rebuilt[name]; done || held.frozen || held.placeholder {
			continue
		}

		date := st.dateOf(held.spec)
		if date.Equal(held.fs.ModifiedAt) {
			continue
		}

		if !cloned {
			next.sets, next.flagSets, next.byKey = maps.Clone(
				next.sets,
			), maps.Clone(
				next.flagSets,
			), maps.Clone(
				next.byKey,
			)
			cloned = true
		}

		moved := *held
		moved.fs = withDate(held.fs, date)
		next.sets[name] = &moved
		next.flagSets[name] = moved.fs

		for _, key := range held.spec.keys {
			next.byKey[key] = moved.fs
		}

		st.built.Rebuilt = append(st.built.Rebuilt, Rebuilt{Name: name, Old: held.fs, New: moved.fs})
	}
}

// withDate is a flag set with the same flags and another date. The fields are copied one by one: a FlagSet holds a memo
// that must not be copied.
func withDate(old *FlagSet, date time.Time) *FlagSet {
	return &FlagSet{
		Flags:            old.Flags,
		Segments:         old.Segments,
		flagSigs:         old.flagSigs,
		enc:              old.enc,
		uses:             old.uses,
		dynTerms:         old.dynTerms,
		inlineLimits:     old.inlineLimits,
		hasPendingInline: old.hasPendingInline,
		Name:             old.Name,
		State:            old.State,
		Hash:             old.Hash,
		APIKeys:          old.APIKeys,
		Rejected:         old.Rejected,
		ModifiedAt:       date,
	}
}
