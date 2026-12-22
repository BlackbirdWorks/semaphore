package flagruntime

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// The states of a flag set (issue 6).
const (
	// StateServing: every source is current and every flag is valid.
	StateServing SetState = "serving"
	// StateDegraded: the flag set serves, but a source is stale or missing, a flag was rejected, an entry
	// problem was reported, or a source does not resolve.
	StateDegraded SetState = "degraded"
	// StatePending: no source of the flag set was ever loaded, or its entry is invalid and it never had a valid
	// definition; it serves zero flags (its keys still route to it).
	StatePending SetState = "pending"
	// StateWithdrawn: the publisher removed the flag set. It is the state of the entries of Status.Withdrawn and
	// of the Removed change event; a withdrawn flag set is not in FlagSets and its keys are not routed.
	StateWithdrawn SetState = "withdrawn"
)

// hexBase is the base of the text form of [FlagSet.ConfigETag].
const hexBase = 16

// SetState is the state of a flag set.
type SetState string

// Runtime is one immutable generation of what the relay serves. Nothing may mutate a Runtime or anything it
// reaches (the maps, the flag sets, the flags, the variation values, the status): they are shared between
// generations and read without a lock.
type Runtime struct {
	// FlagSets are the flag sets by name. A flag set that did not change is the same pointer as in the
	// previous Runtime.
	FlagSets map[string]*FlagSet
	// ByKey routes an API key to its flag set. It is rebuilt for every generation that changes a flag set
	// or a key: O(keys), not O(flags).
	ByKey map[string]*FlagSet
	// AdminKeys are the admin keys of the bootstrap file.
	AdminKeys map[string]struct{}
	// keys is the lookup table of ByKey and AdminKeys, set by indexKeys.
	keys *keyTable
	// Public is the flag set that serves the requests without an API key: the flag sets published without a key,
	// merged into one namespace. Nil when the generation has none: such a request is refused.
	Public *FlagSet
	// Status is the status tree of this runtime.
	Status *Status
	// ConfigDate is [Content.CreatedAt] of the generation this runtime serves: zero for the relay.
	ConfigDate time.Time
	// Generation is the manifest generation of the content.
	Generation uint64
	// Snapshot is a local counter, strictly increasing with every successful swap.
	Snapshot uint64
}

// FlagSet is the immutable flag table of one flag set. It is reused by pointer across generations while its
// definition and the content of its sources are unchanged.
type FlagSet struct {
	ModifiedAt time.Time
	// preTags is the memo of PreTaggable, made by the first call.
	preTags *preTagTable
	Flags   map[string]*flagdef.InternalFlag
	// Segments is what the rules of the flag set can use as segments, nil when the flag set has none.
	Segments *SetSegments
	// flagCatalogs is, for the merged public flag set of several sources, the catalog of the flag set that each flag
	// comes from: a segment name is looked up in the namespace of the flag set of the flag, never in a merged one.
	flagCatalogs map[string]*segment.Catalog
	// flagViews is, for the merged public flag set of several sources, the view of the flag set that each flag comes
	// from, for the flags that use a served dynamic segment: the memberships of a flag are asked of the store of its
	// own flag set, never of another one that has a segment of the same name.
	flagViews map[string]*segmentruntime.View
	// enc is the encoded variation values of the flags of the set, made when the flags were loaded; read only.
	enc encodings
	// flagSigs is, for each flag of the set that uses segments, a hash of the segments it uses (members included). Two
	// builds of a flag set that hold the same flag pointer differ for a flag when its signature differs.
	flagSigs map[string]uint64
	// dynTerms is, for each flag that uses a served dynamic segment, the terms that the view serves: what an
	// evaluation fetches in one batch before the rules run.
	dynTerms map[string][]segment.Term
	// uses is, for each flag of the set that uses segments or holds a wide number, the segments it uses and whether one
	// is dynamic or refused without inlining.
	uses map[string]segUse
	// inlined holds the lazily computed inlining outcomes for flags in uses, populated once by inlineOnce.
	inlined map[string]inlineOutcome
	change  *changeMemo
	// config is the stored encoding of the flags of the configuration answer, made by the first call of ConfigBody.
	config *configEncoding
	// fullTag is the configuration tag of the answer that lists every flag, made by the first call of ConfigTag.
	fullTag atomic.Pointer[fullConfigTag]
	// fullBody is the body of the answer that lists every flag, made by the first call of ConfigBody for an
	// enrichment.
	fullBody atomic.Pointer[fullConfigBody]
	Name     string
	State    SetState
	// sorted is the sorted keys of the flags, made by the first call of sortedKeys.
	sorted []string
	// ordered is the flags in the order of sorted with what an evaluation looks up for each, made with sorted.
	ordered []orderedFlag
	// dated is the sorted keys of the flags that depend on the date, made by the first call of datedKeys.
	dated []string
	// bounds is the sorted dates at which a flag of the set may be served differently (steps, experimentation windows),
	// each once, made by the first call of boundDates.
	bounds           []time.Time
	inlineLimits     InlineLimits
	Hash             uint64
	APIKeys          int
	Rejected         int
	hasPendingInline bool
	changeOnce       sync.Once
	configOnce       sync.Once
	inlineOnce       sync.Once
	preTagOnce       sync.Once
	sortedOnce       sync.Once
	datedOnce        sync.Once
	boundsOnce       sync.Once
}

// Holder is the one place readers get the current Runtime from. The zero value is usable: the first Load stores
// one empty Runtime, so Load does not allocate afterwards. [NewHolder] stores it up front.
type Holder struct {
	p atomic.Pointer[Runtime]
	// subs are the functions called after each store, see [Holder.OnStore]. They are replaced as a whole, never
	// changed, so the store reads them without a lock.
	subs atomic.Pointer[[]func(*Runtime)]
	// subscribe orders the callers of OnStore.
	subscribe sync.Mutex
}

// inProcessForm is what the configuration route serves an in-process client for a flag: the refused form for the
// reason, else the flag with the members of its segments written in its rules, else the flag as it is (neither set).
type inProcessForm struct {
	inlined *flagdef.InternalFlag
	refusal string
}

// FlagSetByName returns the flag set with a name; [PublicName] names the public flag set, when there is one. It does
// not allocate.
func (r *Runtime) FlagSetByName(name string) (*FlagSet, bool) {
	if name == PublicName {
		return r.Public, r.Public != nil
	}

	fs, ok := r.FlagSets[name]

	return fs, ok
}

// ConfigETag is the identity of the configuration the flag set serves: the hash of its flags (and of the segments
// they use), in hexadecimal. It depends on the content only, so every replica that serves the same content has the
// same value, and a rebuild that changes nothing keeps it.
func (f *FlagSet) ConfigETag() string { return strconv.FormatUint(f.Hash, hexBase) }

// Flag returns the flag with a name. It does not allocate.
func (f *FlagSet) Flag(name string) (*flagdef.InternalFlag, bool) {
	if f == nil {
		return nil, false
	}

	fl, ok := f.Flags[name]

	return fl, ok
}

// SegmentCatalogFor is the catalog that the flag evaluates against: the one of the flag set it comes from. A flag set
// of one source has one catalog; the merged public flag set keeps the catalog of the source of each flag.
func (f *FlagSet) SegmentCatalogFor(flagKey string) *segment.Catalog {
	if f != nil && f.flagCatalogs != nil {
		return f.flagCatalogs[flagKey]
	}

	return f.SegmentCatalog()
}

// SegmentCatalog is the catalog of the segments of the flag set, nil when it has none. It does not allocate.
func (f *FlagSet) SegmentCatalog() *segment.Catalog {
	if f == nil || f.Segments == nil {
		return nil
	}

	return f.Segments.Catalog
}

// NewHolder returns a Holder that holds a valid empty Runtime.
func NewHolder() *Holder {
	h := &Holder{}
	h.p.Store(newEmptyRuntime())

	return h
}

// Load returns the current Runtime. It never returns nil and does not allocate once the Holder holds a Runtime.
func (h *Holder) Load() *Runtime {
	if r := h.p.Load(); r != nil {
		return r
	}

	h.p.CompareAndSwap(nil, newEmptyRuntime())

	return h.p.Load()
}

// OnStore registers callback to be called with each Runtime that is stored from now on, on the goroutine that stores
// it, right after the store. A reader that loads the Runtime between the store and the call sees the new Runtime
// already, so callback is for work that makes later requests cheaper (a table of views), never for what a request
// needs to be correct. It must be quick and must not block: it holds up the engine.
//
// A callback must not panic. If it does, the holder recovers, logs it at the error level through the logger of the
// engine (the one the context of the store carries) and goes on: the other callbacks are called and the swap ends, so
// the engine state and the statistics always match the Runtime that readers see. The callbacks of a Holder are kept
// for its life: there is no way to remove one, so register one only for an owner that lives as long as the Holder
// (the adapter of a core does).
//
// A callback registered concurrently with a store may or may not be called for that store, so the registrant loads
// the current Runtime after it registered, to cover the Runtime it did not see.
func (h *Holder) OnStore(callback func(*Runtime)) {
	h.subscribe.Lock()
	defer h.subscribe.Unlock()

	var next []func(*Runtime)
	if current := h.subs.Load(); current != nil {
		next = append(next, *current...)
	}

	next = append(next, callback)
	h.subs.Store(&next)
}

// store publishes a Runtime: the only write of the Holder, made by the engine goroutine. A panic of a callback is
// recovered, see [Holder.OnStore].
func (h *Holder) store(ctx context.Context, r *Runtime) {
	h.p.Store(r)

	if subs := h.subs.Load(); subs != nil {
		for _, callback := range *subs {
			callOnStore(ctx, callback, r)
		}
	}
}

// callOnStore calls one callback of OnStore and recovers its panic, so that one callback cannot cut the swap short.
func callOnStore(ctx context.Context, callback func(*Runtime), r *Runtime) {
	defer func() {
		if recovered := recover(); recovered != nil {
			logctx.From(ctx).LogAttrs(
				ctx, slog.LevelError, "a function of the holder panicked after a store: the swap goes on",
				slog.String("panicType", fmt.Sprintf("%T", recovered)), slog.Uint64("generation", r.Generation),
				slog.Uint64("snapshot", r.Snapshot),
			)
		}
	}()

	callback(r)
}

func newEmptyRuntime() *Runtime {
	empty := &Runtime{
		FlagSets:  map[string]*FlagSet{},
		ByKey:     map[string]*FlagSet{},
		AdminKeys: map[string]struct{}{},
		Status: &Status{
			FlagSets: map[string]*FlagSetStatus{},
			Objects:  map[string]*ObjectStatus{},
		},
	}
	empty.indexKeys()

	return empty
}

// SegmentUse tells which segments the rules of a flag use (sorted names, scheduled steps included; nil for a flag
// that uses none) and whether the flag needs the server to be evaluated: one of them is dynamic (its members live in a
// store) or cannot be resolved by the flag set (no source defines it). It does not allocate.
func (f *FlagSet) SegmentUse(flagKey string) ([]string, bool) {
	if f == nil {
		return nil, false
	}

	use := f.uses[flagKey]

	// a segment that is written into the rules needs no server; a public flag set never writes its members, so the
	// relay evaluates its flags
	if use.unresolved || use.public || use.lookup || use.unserved {
		return use.names, true
	}

	if !use.dynamic {
		return use.names, false
	}

	return use.names, f.inlineOutcomeOf(flagKey).inlined == nil
}

// SegmentKind tells the kind of the segments that the rules of a flag use: lookup when one is a lookup segment, else
// snapshot when one is a snapshot segment, else generic (also for a flag that uses none).
func (f *FlagSet) SegmentKind(flagKey string) flagdef.SegmentKind {
	if f == nil {
		return flagdef.SegmentKindGeneric
	}

	return f.uses[flagKey].kind
}

// WideNumberRefusal returns the reason that a flag is not served to in-process clients for an integer outside the
// 32-bit range (see [flagdef.InternalFlag.WideNumberRefusal]), empty for a flag that has none. It was made when the
// flag set was built and does not allocate.
func (f *FlagSet) WideNumberRefusal(flagKey string) string {
	if f == nil {
		return ""
	}

	return f.uses[flagKey].wide
}

// AwaitedSnapshots returns the connection of each snapshot segment that a flag of the flag set is waiting for before it
// can be written into the rules of an in-process client: the segment has not completed its first pull, and nothing
// else refuses the flag. A segment is listed once, however many flags use it. It is empty once the flag set is built
// with the members.
func (f *FlagSet) AwaitedSnapshots() []string {
	if f == nil || !f.hasPendingInline {
		return nil
	}

	f.ensureInlined()

	names := map[string]struct{}{}

	for _, out := range f.inlined {
		for _, name := range out.awaits {
			names[name] = struct{}{}
		}
	}

	if len(names) == 0 {
		return nil
	}

	out := make([]string, 0, len(names))

	for _, name := range slices.Sorted(maps.Keys(names)) {
		out = append(out, f.Segments.snapConn[name])
	}

	return out
}

// InProcess returns what the configuration route serves an in-process client for a flag that uses segments: the flag
// with the members of its segments written in its rules (and the empty reason), or the reason that the flag is refused
// (and nil). Both are empty for a flag that uses no segment.
func (f *FlagSet) InProcess(flagKey string) (*flagdef.InternalFlag, string) {
	if f == nil {
		return nil, ""
	}

	use := f.uses[flagKey]
	if len(use.names) == 0 {
		return nil, ""
	}

	if refusal := f.inProcessRefusal(flagKey); refusal != "" {
		return nil, refusal
	}

	return f.inlineOutcomeOf(flagKey).inlined, ""
}

// ensureInlined computes the inlining outcome and awaited snapshots for every keyed candidate flag of the set, once,
// in sorted flag-key order so FlagSetBytes is spent deterministically.
func (f *FlagSet) ensureInlined() {
	f.inlineOnce.Do(func() {
		var frags memberFragments

		build := &inlineBuild{frags: &frags, limits: f.inlineLimits}
		left := f.inlineLimits.FlagSetBytes
		out := make(map[string]inlineOutcome, len(f.uses))

		for _, key := range slices.Sorted(maps.Keys(f.uses)) {
			use := f.uses[key]
			if len(use.names) == 0 {
				continue
			}

			var res inlineOutcome

			if use.staticRefusal == "" {
				inlined, used, reason := inlineFlag(f.Flags[key], f.Segments, build, left)
				left -= used

				if inlined != nil {
					res.inlined = inlined
				} else {
					res.refusal = reason
				}
			}

			res.awaits = awaitedSnapshots(f.Flags[key], &use, res.inlined, f.Segments, left)
			if res.inlined != nil || res.refusal != "" || len(res.awaits) > 0 {
				out[key] = res
			}
		}

		f.inlined = out
	})
}

func (f *FlagSet) inlineOutcomeOf(flagKey string) inlineOutcome {
	if f == nil || !f.hasPendingInline {
		return inlineOutcome{}
	}

	f.ensureInlined()

	return f.inlined[flagKey]
}

// inProcessRefusal is the reason that the configuration route refuses the flag to in-process clients, empty for a flag
// it serves as it is: the reason of the kind of segments the flag uses, else the number outside the 32-bit range. The
// configuration body, its tag and the change notice all follow it.
func (f *FlagSet) inProcessRefusal(flagKey string) string {
	if f == nil {
		return ""
	}

	use := f.uses[flagKey]
	if len(use.names) > 0 {
		if use.staticRefusal != "" {
			return use.staticRefusal
		}

		if out := f.inlineOutcomeOf(flagKey); out.inlined == nil {
			return out.refusal
		}
	}

	return use.wide
}

// hasInProcessForm reports whether the flag has a refusal or inlined form for in-process clients, without triggering
// lazy segment inlining.
func (f *FlagSet) hasInProcessForm(flagKey string) bool {
	if f == nil {
		return false
	}

	use := f.uses[flagKey]

	return len(use.names) > 0 || use.wide != ""
}

// inProcessRefusedCount is the number of flags of the flag set whose rules use segments or that hold an integer
// outside the 32-bit range: the configuration route serves them disabled to an in-process provider.
func (f *FlagSet) inProcessRefusedCount() int {
	if f == nil {
		return 0
	}

	count := 0

	for key, use := range f.uses {
		if use.wide != "" {
			count++

			continue
		}

		if len(use.names) == 0 {
			continue
		}

		if use.staticRefusal != "" || f.inlineOutcomeOf(key).inlined == nil {
			count++
		}
	}

	return count
}

// usesDynamicSegment tells whether the rules of a flag use a dynamic segment. It does not allocate, and costs nothing
// for a flag set that has no flag that uses segments.
func (f *FlagSet) usesDynamicSegment(flagKey string) bool {
	if f == nil || f.uses == nil {
		return false
	}

	return f.uses[flagKey].dynamic
}

// inProcessFormOf is the form of the flag in the flag set.
func (f *FlagSet) inProcessFormOf(flagKey string) inProcessForm {
	if f == nil {
		return inProcessForm{}
	}

	refusal := f.inProcessRefusal(flagKey)
	if refusal != "" {
		return inProcessForm{refusal: refusal}
	}

	use := f.uses[flagKey]
	if len(use.names) > 0 {
		return inProcessForm{inlined: f.inlineOutcomeOf(flagKey).inlined}
	}

	return inProcessForm{}
}

// active tells whether the flag is served in another form than the one the flag set stores.
func (p inProcessForm) active() bool { return p.refusal != "" || p.inlined != nil }

// served is the flag in the form, the stored flag being the flag as the flag set stores it.
func (p inProcessForm) served(stored *flagdef.InternalFlag) *flagdef.InternalFlag {
	if p.refusal != "" {
		return stored.ServedRefusedFor(p.refusal)
	}

	return p.inlined.WithDefaultTracking()
}
