package segmentruntime

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The cadence of the check of a cache (DAX), which keeps its state true when no lookup does: while the state is not
// ok, the first check is at once, then after acceleratorRetry, doubling up to acceleratorIdle (the doubling starts
// again when the state is ok); while it is ok, one check for each acceleratorIdle, and none when a lookup went through
// the cache in that time.
const (
	acceleratorRetry = 5 * time.Second
	acceleratorIdle  = time.Minute
	acceleratorGrow  = 2
)

// firstPollSpread bounds the jitter of the first poll of a binding, and the pause before a holder that never loaded is
// read again.
const firstPollSpread = time.Second

// overdueAfter is how many intervals a held set may go without a refresh that worked before it answers STALE.
const overdueAfter = 3

// The spans of the background work of a binding: the check of the version keys, and the refresh of the snapshot sets.
// The requests to the store that they make are their children, so none is an orphan.
const (
	versionOperation     = "version check"
	probeOperation       = "store check"
	acceleratorOperation = "accelerator check"
	snapshotOperation    = "snapshot refresh"
	holdOperation        = "hold refresh"
)

// ErrNoSnapshotSource is the reason of a snapshot definition on a connection that cannot read the members of a set.
var ErrNoSnapshotSource = errors.New("the connection cannot read the members of a segment: use mode: lookup")

var errAcceleratorFailing = errors.New("the accelerator check failed")

// bindKey is what one binding serves: the definitions of one segments object on one connection, the name of the
// connection. It is all that separates two bindings of one object: the missing key of a segment is a property of the
// segment (see [BoundDefinition.Missing]), so segments that differ in it are looked up in one call.
type bindKey string

// segmentExpected holds the relay's own settings for one segment definition, used to detect writer setting mismatches.
type segmentExpected struct {
	normalize  string
	layout     string
	mode       string
	maxIDBytes int
}

// segBinding is the dynamic segments of one segments object (one checksum) on one connection: one resolver (cache,
// coalescing, breaker) for the lookup mode, one holder for each snapshot segment, one poll of the version keys. It is
// shared by every flag set and every generation that uses the object, built once and carried over by pointer while the
// checksum of the object is. It holds no connection and no goroutine: dropping the last reference releases it.
type segBinding struct {
	tracing        tracing.Providers
	source         segment.SnapshotSource
	ownSource      segment.SnapshotSource
	sizer          segment.Sizer
	initer         segment.Initializer
	accel          segment.AcceleratorChecker
	versioner      segment.Versioner
	meta           segment.MetaWatcher
	lastClass      map[string]snapshot.Class
	apply          func()
	sources        map[string]VersionSource
	lastOK         map[string]time.Time
	res            *resolver.Resolver
	ids            map[string]string
	holders        map[string]*snapshot.Holder
	srcs           map[string]*switchSource
	refused        map[string]error
	versionKeys    map[string]bool
	expected       map[string]segmentExpected
	formatWarned   map[string]string
	mismatchWarned map[string]string
	metaErr        failureNote
	connection     string
	probeErr       failureNote
	holdErr        failureNote
	holds          []string
	lookups        []string
	snapshots      []string
	pullTimeout    time.Duration
	snapInterval   time.Duration
	lookupInterval time.Duration
	metaInterval   time.Duration
	snapNext       atomic.Int64
	lookupNext     atomic.Int64
	metaNext       atomic.Int64
	next           atomic.Int64
	mu             sync.Mutex
	armed          atomic.Bool
	probed         atomic.Bool
	accelNext      atomic.Int64
	accelWait      atomic.Int64
	accelRunning   atomic.Bool
	versioned      bool
	metaLookups    bool
	// metaFailed is true when the read of the metadata of the running pass failed.
	metaFailed bool
	// ownVersions is true when the versioner acts on what it reads, so it reads each version itself.
	ownVersions bool
}

// Cache builds the bindings of one segments object when a flag set first uses them, and keeps them for the life
// of the object.
type Cache struct {
	env   *Env
	defs  map[bindKey][]*flagspec.SegmentDefinition
	keyOf map[string]bindKey
	built map[bindKey]bound
	carry *carry
	mu    sync.Mutex
}

// carry is what the previous generation of a segments object built and a definition of the new one with the same
// identity takes over: the holder of a snapshot segment with its state, and the resolver (and its cache) of the lookup
// definitions of a connection when none of them changed. A changed or new definition starts empty.
type carry struct {
	holders map[string]carriedHolder
	lookups map[bindKey]carriedLookup
}

type carriedHolder struct {
	holder *snapshot.Holder
	src    *switchSource
	id     string
}

// carriedLookup is the resolver of the lookup segments of a connection. The next generation keeps it and swaps, for
// each segment, the object of the segment (its cache, breaker and version) when the definition of the segment changed.
type carriedLookup struct {
	res *resolver.Resolver
	// frozen is, for each binding on res of a flag set which keeps the flags it had, the identity of every lookup
	// definition of that binding. The poll of such a binding reads all of them with its own store settings, so res is
	// taken over only by a binding with exactly the same lookups: any other one would let either binding read, under
	// its definitions, what the other serves.
	frozen []map[string]string
}

type bound struct {
	b   *segBinding
	err error
}

// buildCarry is what a binding takes over from the previous generation of its object.
type buildCarry struct {
	holders map[string]carriedHolder
	// missing is what a missing key means for each snapshot segment.
	missing map[string]segment.MissingKey
	lookup  carriedLookup
}

// passError is a failure of a pass with the span context of the pass step that failed: the loop logs the failure
// after the pass has ended its span, and gives the line the IDs of that span (the handler of the service logger reads
// them from the context). The text is the one of the failure.
type passError struct {
	err  error
	span trace.SpanContext
}

// holderError is the failure of the refresh of one holder: the class says whether the store failed or answered with
// an error about this set.
type holderError struct {
	err   error
	name  string
	class snapshot.Class
}

// pollEnv is what a poll needs of the loop: the time of the loop, read when an operation ends, and a call before each
// operation that tells the pass is alive.
type pollEnv struct {
	now      func() time.Time
	progress func()
	// changed (optional) is called after a refresh that swapped the member set of a snapshot segment in, or dropped it.
	changed func()
	// share (optional) is what the pass has read already, for the bindings that read the same.
	share *passShare
}

// failureNote remembers the last failure of one step of a binding, so that a failure that repeats is reported once
// and not at every pass. It compares the text of the two attempts, not their types: a store builds a new error value
// for each attempt, so the values are never equal, and the text is the one thing that two attempts of the same failure
// share. It is the single place that compares it, and it never decides a class.
type failureNote struct{ text string }

// defIdentity is what a binding needs to serve a definition the same way: everything of the definition except its name
// and its failure policy (the catalog applies that one). The definition is compared as it is written, with the
// omitted mode, missing key and layout read as their defaults: a lookup segment whose definition changed in any field
// (the connection, key, layout, missing key, each key of the version, the lru) is a new object with an empty cache,
// breaker and version. That includes an lru that changes nothing: adding `lru: {}` or `lru: {ttl: 30s}` (the default)
// is a change of the text and resets the object. For a snapshot definition the interval of the version does not
// count: the interval is the one of the binding.
func defIdentity(def *flagspec.SegmentDefinition, lookupLayout segment.Layout) string {
	same := *def
	same.Name, same.OnError = "", ""
	same.Mode = string(segment.Mode(def.Mode).Effective())
	same.MissingKey = string(segment.MissingKey(def.MissingKey).Effective())

	// an omitted layout is the layout that the store binds: a snapshot segment is a set on every store, a lookup segment
	// is what the kind of the store says (the set on Redis and Valkey, the keys layout on DynamoDB), so writing out the
	// layout that applies keeps the cache and any effective change drops it
	if same.Layout == "" {
		same.Layout = string(segment.LayoutSet)

		if !isSnapshot(def) && lookupLayout != "" {
			same.Layout = string(lookupLayout)
		}
	}

	if isSnapshot(def) {
		if same.Version != nil {
			version := *same.Version
			version.Interval = ""
			same.Version = &version
		}
	}

	data, err := json.Marshal(&same, jsonkit.Wire())
	if err != nil {
		return def.Name // cannot happen for this struct: the name makes it a different identity
	}

	return string(data)
}

// carryOf is what the new generation can take over from the cache of the previous one: only from bindings that were
// built (a flag set of the previous generation used them, so the loop kept their sets fresh), and only for a name that
// is still a snapshot definition with the same identity, or a connection that still has definitions. What nobody
// references is not kept: a set that was not refreshed for a while must not come back as it was. It keeps no reference
// to the previous cache.
func carryOf(prev *Cache, snapshots map[string]string, keys map[bindKey]struct{}, frozen []*View) *carry {
	out := &carry{holders: map[string]carriedHolder{}, lookups: map[bindKey]carriedLookup{}}
	if prev == nil {
		return out
	}

	prev.mu.Lock()
	defer prev.mu.Unlock()

	for key, held := range prev.built {
		if held.b == nil {
			continue
		}

		for name, holder := range held.b.holders {
			if id, ok := snapshots[name]; ok && id == held.b.ids[name] {
				out.holders[name] = carriedHolder{holder: holder, src: held.b.srcs[name], id: id}
			}
		}

		if _, still := keys[key]; still && held.b.res != nil {
			out.lookups[key] = carriedLookup{res: held.b.res, frozen: frozenIdentities(frozen, held.b.res)}
		}
	}

	return out
}

// takenBy tells whether the next binding may take the resolver over. A store with metadata keeps state of its own in
// each provider, which only the poll of that provider's binding updates: a resolver that a frozen flag set is on keeps
// the provider it has, so that the binding of the frozen set goes on polling the one that answers it.
func (c carriedLookup) takenBy(next *segBinding, binding *Binding) bool {
	if len(c.frozen) > 0 && binding.Meta != nil {
		return false
	}

	return c.servedAs(next)
}

// servedAs tells whether the binding has the lookups of every binding of a frozen flag set on the resolver, no more
// and no fewer, each defined the same way.
func (c carriedLookup) servedAs(b *segBinding) bool {
	return !slices.ContainsFunc(c.frozen, func(ids map[string]string) bool {
		return len(ids) != len(b.lookups) ||
			slices.ContainsFunc(b.lookups, func(name string) bool { return ids[name] != b.ids[name] })
	})
}

// frozenIdentities is what the bindings of the views that are on res are configured from: the identity of each lookup
// definition of each of them.
func frozenIdentities(views []*View, res *resolver.Resolver) []map[string]string {
	var out []map[string]string

	for _, view := range views {
		if view == nil {
			continue
		}

		for _, group := range view.groups {
			if group.bind.res != res {
				continue
			}

			ids := make(map[string]string, len(group.bind.lookups))
			for _, name := range group.bind.lookups {
				ids[name] = group.bind.ids[name]
			}

			out = append(out, ids)
		}
	}

	return out
}

// NewCache groups the definitions of a document that the relay can serve. It binds nothing. frozen are the views of
// the flag sets that keep the flags they had: what they look up stays as it is, whatever the document says now.
func NewCache(
	env *Env, doc *flagspec.SegmentsDocument, rejected map[string]struct{}, prev *Cache, frozen []*View,
) *Cache {
	if !env.Enabled() {
		return nil
	}

	cache := &Cache{
		env: env, defs: map[bindKey][]*flagspec.SegmentDefinition{}, keyOf: map[string]bindKey{},
		built: map[bindKey]bound{},
	}

	for i := range doc.Segments {
		def := &doc.Segments[i]
		if _, bad := rejected[def.Name]; bad || def.Connection == "" {
			continue
		}

		key := bindKey(def.Connection)
		cache.defs[key] = append(cache.defs[key], def)
		cache.keyOf[def.Name] = key
	}

	if len(cache.defs) == 0 {
		return nil
	}

	snapshots := map[string]string{}

	for _, defs := range cache.defs {
		for _, def := range defs {
			if isSnapshot(def) {
				snapshots[def.Name] = defIdentity(def, "")
			}
		}
	}

	keys := make(map[bindKey]struct{}, len(cache.defs))

	for key, defs := range cache.defs {
		if slices.ContainsFunc(defs, func(def *flagspec.SegmentDefinition) bool { return !isSnapshot(def) }) {
			keys[key] = struct{}{}
		}
	}

	cache.carry = carryOf(prev, snapshots, keys, frozen)

	return cache
}

// Commit applies what the bindings built for this generation carry over from the running one (new settings of the
// caches, the versions): the generation is now the running one. A binding that was never built has nothing to apply.
func (c *Cache) Commit() {
	if c == nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, held := range c.built {
		if held.b != nil && held.b.apply != nil {
			held.b.apply()
			held.b.apply = nil
		}
	}
}

// binding returns the binding that serves the segment, built on first use. The segment is a served dynamic definition
// of the object that the cache was made for.
func (c *Cache) binding(name string) (*segBinding, error) {
	key := c.keyOf[name] // the caller asks for a served dynamic definition of the object: it is there

	c.mu.Lock()
	defer c.mu.Unlock()

	held, done := c.built[key]
	if done {
		return held.b, held.err
	}

	b, err := c.env.bindObject(key, c.defs[key], c.carry)
	c.built[key] = bound{b, err}

	// what was not taken is not kept: the cache of a changed definition goes with the previous generation
	delete(c.carry.lookups, key)

	for _, def := range c.defs[key] {
		delete(c.carry.holders, def.Name)
	}

	return b, err
}

// isSnapshot reports whether the definition is served from a held set.
func isSnapshot(def *flagspec.SegmentDefinition) bool {
	return segment.Mode(def.Mode).Effective() == segment.ModeSnapshot
}

// boundDefinitions are what the binder is told of the definitions of a connection.
func (e *Env) boundDefinitions(defs []*flagspec.SegmentDefinition) []BoundDefinition {
	bounds := make([]BoundDefinition, 0, len(defs))

	for _, def := range defs {
		noCache := e.tuning(def.LRU).NoCache

		bounds = append(bounds, BoundDefinition{
			Name: def.Name, Key: def.Key, Layout: segment.Layout(def.Layout), Mode: segment.Mode(def.Mode).Effective(),
			Missing:     segment.MissingKey(def.MissingKey).Effective(),
			VersionKey:  versionKey(def),
			MetaVersion: followsMeta(def, noCache),
			NoVersion:   !declaresVersion(def),
			MaxIDBytes:  e.maxIDBytes(),
		})
	}

	return bounds
}

// maxIDBytes is segments.resolver.maxIdBytes, zero when it is not set.
func (e *Env) maxIDBytes() int {
	if e.Resolver == nil {
		return 0
	}

	return intOr(e.Resolver.MaxIDBytes)
}

func (e *Env) bindObject(
	key bindKey, defs []*flagspec.SegmentDefinition, carried *carry,
) (*segBinding, error) {
	segs := map[string]resolver.SegmentOptions{}
	out := newSegBinding(key, e)
	values := map[string]string{}
	reuse := map[string]carriedHolder{}

	binding, err := e.Binder.Bind(string(key), e.boundDefinitions(defs))
	if err != nil {
		return nil, fmt.Errorf("bind the segments of connection %q: %w", key, err)
	}

	snapMissing := map[string]segment.MissingKey{}
	expectedNorm := string(cmp.Or(e.tuning(nil).Normalize, resolver.NormalizeNone))
	expectedMaxID := cmp.Or(e.maxIDBytes(), resolver.DefaultMaxIDBytes)

	for _, def := range defs {
		interval := pollInterval(def)
		if def.Version == nil || def.Version.Key == "" {
			interval = DefaultVersionInterval
		}

		id := defIdentity(def, binding.LookupLayout)
		out.ids[def.Name] = id
		out.expected[def.Name] = expectedSettingOf(def, binding.LookupLayout, expectedNorm, expectedMaxID)

		if isSnapshot(def) {
			out.addSnapshotDef(def, id, interval, carried, snapMissing, reuse)

			continue
		}

		out.addLookupDef(e, def, id, interval, binding, segs, values)
	}

	slices.Sort(out.lookups)
	slices.Sort(out.snapshots)

	out.arm(segs, binding)
	out.followMeta(defs, binding, segs)

	lookup := carried.lookups[key]
	if !lookup.takenBy(out, binding) {
		lookup = carriedLookup{} // a flag set that keeps its flags keeps the resolver, with its store settings
	}

	out.build(
		e,
		binding,
		key,
		segs,
		values,
		&buildCarry{holders: reuse, lookup: lookup, missing: snapMissing},
	)

	return out, nil
}

func (b *segBinding) addSnapshotDef(
	def *flagspec.SegmentDefinition, id string, interval time.Duration, carried *carry,
	snapMissing map[string]segment.MissingKey, reuse map[string]carriedHolder,
) {
	b.snapshots = append(b.snapshots, def.Name)
	b.snapInterval = minInterval(b.snapInterval, interval)
	snapMissing[def.Name] = segment.MissingKey(def.MissingKey)

	if old, ok := carried.holders[def.Name]; ok && old.id == id {
		reuse[def.Name] = old
	}
}

func (b *segBinding) addLookupDef(
	env *Env, def *flagspec.SegmentDefinition, id string, interval time.Duration, binding *Binding,
	segs map[string]resolver.SegmentOptions, values map[string]string,
) {
	opts := env.tuning(def.LRU)
	if def.Breaker != nil {
		applyBreaker(&opts, def.Breaker)
	}

	opts.Identity = id
	// a segment without a cache has no entries that a version could invalidate: its version key is not read
	opts.Versioned = readsVersionKey(def, opts.NoCache, binding)
	opts.Missing = segment.MissingKey(def.MissingKey).Effective()

	// a set layout that has a cache may be held whole once the store can count and list it; that is decided after
	// the binding is known
	if holdable(def, opts.NoCache, binding.LookupLayout) {
		b.holds = append(b.holds, def.Name)
	}

	segs[def.Name] = opts
	b.lookups = append(b.lookups, def.Name)

	if opts.Versioned {
		b.markVersioned(def.Name, interval)
	}

	if def.Version != nil && def.Version.Value != "" {
		values[def.Name] = def.Version.Value
	}
}

func newSegBinding(key bindKey, env *Env) *segBinding {
	return &segBinding{
		connection:     string(key),
		holders:        map[string]*snapshot.Holder{},
		srcs:           map[string]*switchSource{},
		ids:            map[string]string{},
		refused:        map[string]error{},
		lastOK:         map[string]time.Time{},
		expected:       map[string]segmentExpected{},
		formatWarned:   map[string]string{},
		mismatchWarned: map[string]string{},
		pullTimeout:    cmp.Or(env.PullTimeout, DefaultPullTimeout),
		tracing:        env.Tracing,
	}
}

func expectedSettingOf(
	def *flagspec.SegmentDefinition, lookupLayout segment.Layout, expectedNorm string, expectedMaxID int,
) segmentExpected {
	layout := def.Layout
	if layout == "" {
		if isSnapshot(def) {
			layout = string(segment.LayoutSet)
		} else {
			layout = string(cmp.Or(lookupLayout, segment.LayoutSet))
		}
	}

	return segmentExpected{
		normalize:  expectedNorm,
		layout:     layout,
		mode:       string(segment.Mode(def.Mode).Effective()),
		maxIDBytes: expectedMaxID,
	}
}

// readsVersionKey reports whether the poll reads the version key of a lookup definition. A segment without a cache of
// the relay has no entries that a version could drop, so its key is not read, unless the store has a cache of its own
// (DAX) whose bypass window the version opens.
func readsVersionKey(def *flagspec.SegmentDefinition, noCache bool, binding *Binding) bool {
	return versionKey(def) != "" && (!noCache || binding.MetaForUncached)
}

// markVersioned records that the lookup segment declares a version key that the poll reads every interval.
func (b *segBinding) markVersioned(name string, interval time.Duration) {
	if b.versionKeys == nil {
		b.versionKeys = map[string]bool{}
	}

	b.versionKeys[name] = true
	b.versioned = true
	b.lookupInterval = minInterval(b.lookupInterval, interval)
}

// followMeta records where the version of each segment that declares none comes from, on a store that reads the
// metadata of the segment writer. A definition that declares a key or a value keeps it. A snapshot segment follows
// the metadata to know when to pull; a lookup segment with a cache follows it to drop its cached answers and its held
// set when the writer says that the members changed. Metadata is still read for every configured segment so that
// format and writer-setting hints are always checked.
func (b *segBinding) followMeta(
	defs []*flagspec.SegmentDefinition, binding *Binding, segs map[string]resolver.SegmentOptions,
) {
	b.sources = map[string]VersionSource{}

	if binding.Meta != nil && (len(b.snapshots) > 0 || len(b.lookups) > 0) {
		b.meta = binding.Meta
	}

	if binding.Meta != nil && len(b.lookups) > 0 {
		b.metaLookups = true
		b.metaInterval = DefaultVersionInterval
	}

	for _, def := range defs {
		b.followDefMeta(def, binding, segs)
	}
}

func (b *segBinding) followDefMeta(
	def *flagspec.SegmentDefinition, binding *Binding, segs map[string]resolver.SegmentOptions,
) {
	snapshotDef := isSnapshot(def)

	switch {
	case snapshotDef && versionKey(def) != "":
		b.sources[def.Name] = VersionFromKey
	case snapshotDef && versionOf(def).Value != "":
		// a snapshot segment does not use a version value: it is pulled at every refresh, so it has no source
	case binding.Meta == nil, declaresVersion(def):
	case snapshotDef:
		b.sources[def.Name] = VersionFromSDK
	default:
		opts, ok := segs[def.Name]
		if !ok || opts.NoCache && !binding.MetaForUncached {
			return
		}

		opts.Versioned = true
		segs[def.Name] = opts
		b.sources[def.Name] = VersionFromSDK
		b.versioned = true
		b.lookupInterval = minInterval(b.lookupInterval, DefaultVersionInterval)
	}
}

// holdable reports whether a lookup definition may hold its set whole: the set layout (the keys layout has no cheap
// count), a cache, and the cache setting that turns it on.
func holdable(def *flagspec.SegmentDefinition, noCache bool, defaultLayout segment.Layout) bool {
	layout := segment.Layout(def.Layout)
	if layout == "" {
		layout = cmp.Or(defaultLayout, segment.LayoutSet)
	}

	return layout == segment.LayoutSet && !noCache && !def.LRU.HoldOff()
}

// arm turns on the holding of the sets that may be held when the store can count and list them: the others are
// looked up one id at a time.
func (b *segBinding) arm(segs map[string]resolver.SegmentOptions, binding *Binding) {
	if binding.Sizer == nil || binding.Source == nil {
		b.holds = nil

		return
	}

	b.sizer, b.source = binding.Sizer, binding.Source

	for _, name := range b.holds {
		opts := segs[name]
		opts.Hold = true
		segs[name] = opts
	}
}

func (b *segBinding) build(
	env *Env, binding *Binding, key bindKey, segs map[string]resolver.SegmentOptions, values map[string]string,
	take *buildCarry,
) {
	switch {
	case len(segs) == 0:
	case take.lookup.res != nil:
		b.reuseResolver(binding, key, segs, values, take.lookup)
	default:
		b.openResolver(env, binding, key, segs, values)
	}

	if binding.Provider != nil {
		caps := binding.Provider.Capabilities()
		b.initer, b.accel = caps.Initializer, caps.Accelerator
	}

	b.ownSource = binding.Source
	b.lastClass = map[string]snapshot.Class{}
	served := b.snapshots[:0:0]

	for _, name := range b.snapshots {
		if held, ok := take.holders[name]; ok {
			b.takeHolder(name, held)
			served = append(served, name)

			continue
		}

		var src segment.SnapshotSource

		var swap *switchSource

		if binding.Source != nil {
			swap = newSwitchSource(binding.Source)
			src = swap
		}

		holder, err := snapshot.New(name, src, snapshot.Options{Missing: take.missing[name]})
		if err != nil {
			// a store that cannot list members refuses its snapshot definitions alone: its lookups keep working
			b.refused[name] = fmt.Errorf(
				"the segments of connection %q: %w: %w",
				key,
				ErrNoSnapshotSource,
				err,
			)

			continue
		}

		b.holders[name] = holder
		b.srcs[name] = swap
		served = append(served, name)
	}

	b.snapshots = served
}

// takeHolder keeps the holder of the previous generation with the set and the token it holds. It reads through the
// provider of the binding that refreshes it, see [segBinding.refreshHolders].
func (b *segBinding) takeHolder(name string, held carriedHolder) {
	b.holders[name] = held.holder
	b.srcs[name] = held.src
	b.lastClass[name] = held.holder.Status().LastError
}

// reuseResolver keeps the resolver of the previous generation and gives it the segments of this one: a segment whose
// definition did not change keeps its object (cache, breaker, version), one that changed or is new gets a new one, and
// one that is gone is dropped (see [resolver.Resolver.PrepareReconfigure]). Nothing is changed here: the swap is
// applied when the generation is committed, so that a generation that is never used leaves the running one as it is.
func (b *segBinding) reuseResolver(
	binding *Binding,
	key bindKey,
	segs map[string]resolver.SegmentOptions,
	values map[string]string,
	prev carriedLookup,
) {
	reconfigure, err := prev.res.PrepareReconfigure(binding.Provider, segs)
	if err != nil {
		b.refuseLookups(key, err)

		return
	}

	b.apply = func() {
		reconfigure()

		for name, value := range values {
			prev.res.SetVersion(name, value)
		}
	}

	b.res, b.versioner, b.ownVersions = prev.res, binding.Versioner, binding.VersionerKeepsState
	b.versioned = b.versioned && binding.Versioner != nil
}

// openResolver builds the resolver of the lookups of the binding.
func (b *segBinding) openResolver(
	env *Env, binding *Binding, key bindKey, segs map[string]resolver.SegmentOptions, values map[string]string,
) {
	opts := env.options(string(key))
	opts.Segments = segs

	// the wait for a lookup ends at the lookupTimeout of the connection plus resolver.DefaultWaitGrace (50ms) even when
	// the client library does not honour its context; the existence check keeps the call timeout of the resolver
	if bound := binding.LookupBound; bound > 0 {
		callTimeout := cmp.Or(opts.CallTimeout, resolver.DefaultCallTimeout)
		opts.ExistsTimeout = cmp.Or(opts.ExistsTimeout, callTimeout)
		opts.CallTimeout = min(callTimeout, bound)
	}

	res, err := resolver.New(binding.Provider, opts)
	if err != nil {
		b.refuseLookups(key, err)

		return
	}

	for name, value := range values {
		res.SetVersion(name, value)
	}

	b.res, b.versioner, b.ownVersions = res, binding.Versioner, binding.VersionerKeepsState
	b.versioned = b.versioned && binding.Versioner != nil
}

// refuseLookups refuses the lookups of the connection; its snapshot definitions are served on their own.
func (b *segBinding) refuseLookups(key bindKey, err error) {
	for _, name := range b.lookups {
		b.refused[name] = fmt.Errorf("the resolver of connection %q: %w", key, err)
	}

	b.versioned = false
	b.metaLookups = false
	b.lookupInterval = 0
	b.metaInterval = 0
}

func minInterval(cur, other time.Duration) time.Duration {
	if other <= 0 {
		return cur
	}

	if cur == 0 || other < cur {
		return other
	}

	return cur
}

// interval is the shortest interval of the binding: it wakes then, and each part reads when its own is due.
func (b *segBinding) interval() time.Duration {
	return minInterval(minInterval(b.lookupInterval, b.metaInterval), b.snapInterval)
}

// polls reports whether the binding has anything to read off the request path.
func (b *segBinding) polls() bool {
	return b.versioned || b.metaLookups || len(b.holders) > 0 || b.needsProbe() || b.holdsSets() || b.accel != nil
}

// holdsSets reports whether the binding has a lookup segment that holds its set whole (the resolver reads them).
func (b *segBinding) holdsSets() bool { return b.res != nil && len(b.holds) > 0 }

// needsProbe reports whether the provider has an Init that has not worked yet.
func (b *segBinding) needsProbe() bool { return b.initer != nil && !b.probed.Load() }

// checkAccelerator checks the cache when it is due, under a root span of its own (an error status when the check
// finds the cache failing). The pass runs it after the refresh of every binding of the connection and after the
// connection is free for the next pass, so that a cache that does not answer delays neither; the check is bound by the
// pull timeout. It reports whether it moved the deadline of the cache.
func (b *segBinding) checkAccelerator(ctx context.Context, now time.Time, env *pollEnv) bool {
	if b.accel == nil || b.needsProbe() {
		return false
	}

	// the check runs beside the next pass: one owner takes the whole decision (the deadline, the eligibility, the
	// check and the next deadline), so an overlapping pass neither starts a second check right after the first set a
	// future deadline nor replaces the retry wait of a failure
	if !b.accelRunning.CompareAndSwap(false, true) {
		return false
	}

	defer b.accelRunning.Store(false)

	if now.UnixNano() < b.accelNext.Load() {
		return false
	}

	if !b.accel.NeedsAcceleratorCheck() {
		// a lookup through the cache proved it works: a failure after this starts the retry wait again
		b.accelWait.Store(0)
		b.accelNext.Store(now.Add(acceleratorIdle).UnixNano())

		return true
	}

	env.alive()

	spanName, spanOpts := tracing.Background(tracing.ComponentSegments, acceleratorOperation)
	spanCtx, span := b.tracing.Tracer().Start(ctx, spanName, spanOpts...)
	call, cancel := segment.WithBudget(spanCtx, b.pullTimeout)
	state := b.accel.CheckAccelerator(call)

	cancel()

	var failure error
	if state == segment.AcceleratorFailing {
		failure = errAcceleratorFailing
	}

	b.endSpan(ctx, span, failure)

	wait := acceleratorIdle

	if state == segment.AcceleratorOK {
		b.accelWait.Store(0)
	} else {
		wait = min(max(time.Duration(b.accelWait.Load())*acceleratorGrow, acceleratorRetry), acceleratorIdle)
		b.accelWait.Store(int64(wait))
	}

	// the wait runs from the end of the check, not from the start of the pass: the refresh before it does not use it up
	b.accelNext.Store(env.now().Add(wait).UnixNano())

	return true
}

// probe calls Init of the provider, off the request path and under a span of its own. A provider that checks its
// permissions there (the Valkey one: MULTI and EXEC) turns a missing one into a warning, or into this failure when
// the connection asks for it. It is tried again at each poll until it works.
func (b *segBinding) probe(ctx context.Context, env *pollEnv) []error {
	if !b.needsProbe() {
		return nil
	}

	env.alive()

	spanName, spanOpts := tracing.Background(tracing.ComponentSegments, probeOperation)
	spanCtx, span := b.tracing.Tracer().Start(ctx, spanName, spanOpts...)
	pass := span.SpanContext()
	call, cancel := segment.WithBudget(spanCtx, b.pullTimeout)
	err := b.initer.Init(call)

	cancel()
	b.endSpan(ctx, span, err)

	if err == nil {
		b.probed.Store(true)
		b.probeErr.clear()

		return nil
	}

	if b.probeErr.repeats(err) {
		return nil
	}

	return []error{&passError{err: fmt.Errorf("connection %q: %w", b.connection, err), span: pass}}
}

// loaded reports whether every holder has an answer: a set, or the word of the store that the segment is missing.
func (b *segBinding) loaded() bool {
	for _, h := range b.holders {
		if _, status := h.Answer(""); status == segment.StatusStoreError {
			return false
		}
	}

	return true
}

// due reports whether the binding is polled at now, and schedules its next poll. The first poll of a binding is spread
// by jitter so that the bindings of a process do not read the stores in the same tick.
func (b *segBinding) due(now time.Time, jitter func(time.Duration) time.Duration) bool {
	if !b.polls() {
		return false
	}

	if !b.armed.Load() {
		var spread time.Duration
		if jitter != nil {
			spread = jitter(min(b.interval(), firstPollSpread))
		}

		b.next.Store(now.Add(spread).UnixNano())
		b.armed.Store(true)
	}

	return now.UnixNano() >= b.next.Load()
}

func (e *passError) Error() string { return e.err.Error() }

func (e *passError) Unwrap() error { return e.err }

// logContext is ctx with the span of the pass that the failure came from, ctx itself for a failure that has none.
func logContext(ctx context.Context, err error) context.Context {
	if pass, ok := errors.AsType[*passError](err); ok {
		return trace.ContextWithSpanContext(ctx, pass.span)
	}

	return ctx
}

// withoutPass is the failure that a pass reported, without the span of the pass.
func withoutPass(err error) error {
	if pass, ok := errors.AsType[*passError](err); ok {
		return pass.err
	}

	return err
}

func (f *holderError) Error() string { return f.err.Error() }

func (f *holderError) Unwrap() error { return f.err }

func (e *pollEnv) alive() {
	if e.progress != nil {
		e.progress()
	}
}

// poll refreshes the holders and reads the version keys, then schedules the next poll at the earliest deadline of what
// it serves. Each holder has a deadline of its own ([DefaultPullTimeout]): a slow set cannot starve the next one, and
// a pull may take longer than the interval. The failures are the ones that are new: a holder that fails the same way
// as at the last poll is not reported again. Only the end of ctx stops the poll before the last holder.
func (b *segBinding) poll(ctx context.Context, now time.Time, env *pollEnv) []error {
	errs := b.probe(ctx, env)
	metaRead := false

	if len(b.holders) > 0 && (now.UnixNano() >= b.snapNext.Load() || !b.loaded()) {
		spanName, spanOpts := tracing.Background(tracing.ComponentSegments, snapshotOperation)
		spanCtx, span := b.tracing.Tracer().Start(ctx, spanName, spanOpts...)
		pass := span.SpanContext()

		failures := append(b.refreshMeta(spanCtx), b.refreshHolders(spanCtx, env)...)
		metaRead = b.meta != nil

		b.endSpan(ctx, span, errors.Join(failures...))

		for _, failure := range failures {
			errs = append(errs, &passError{err: failure, span: pass})
		}

		b.snapNext.Store(now.Add(b.snapInterval).UnixNano())
	}

	nowNano := now.UnixNano()
	if metaRead && b.metaLookups {
		b.metaNext.Store(now.Add(b.metaInterval).UnixNano())
	}

	versionsDue := b.versioned && nowNano >= b.lookupNext.Load()
	metaDue := b.metaLookups && !metaRead && nowNano >= b.metaNext.Load()

	if b.res != nil && (versionsDue || metaDue) {
		errs = append(errs, b.pollLookups(ctx, now, env, versionsDue, metaDue)...)
	}

	errs = append(errs, b.refreshHeld(ctx, now, env)...)

	next := b.nextWake(now)
	b.next.Store(next)

	return errs
}

func (b *segBinding) pollLookups(
	ctx context.Context, now time.Time, env *pollEnv, versionsDue, metaDue bool,
) []error {
	env.alive()

	spanName, spanOpts := tracing.Background(tracing.ComponentSegments, versionOperation)
	spanCtx, span := b.tracing.Tracer().Start(ctx, spanName, spanOpts...)
	pass := span.SpanContext()

	// The interval says when the next read is due, not how long this one may take: each read is bound by the call
	// timeout of the resolver (the one a request lookup gets), and this deadline only ends a pass that a store
	// ignores. A read cut at the interval would time out on a store whose round trip reaches it, and the
	// connection that the lookups share with it would fail those lookups too. The holders are refreshed first, so a
	// slow read of a version never keeps a snapshot set of the connection waiting.
	// the metadata of the writer is read first (one call for all the segments of the connection), unless the snapshot
	// pass above has just read it; a failed read leaves each segment on its version, so nothing is dropped
	var metaErrs []error
	if metaDue {
		metaErrs = b.refreshMeta(spanCtx)
		b.metaNext.Store(now.Add(b.metaInterval).UnixNano())
	}

	var err error

	if versionsDue {
		call, cancel := segment.WithBudget(spanCtx, b.pullTimeout)
		err = b.res.RefreshVersions(call, sharedVersioner{bind: b, share: env.share})

		cancel()
		b.lookupNext.Store(now.Add(b.lookupInterval).UnixNano())
	}

	spanErr := err
	if spanErr == nil && !versionsDue {
		spanErr = errors.Join(metaErrs...)
	}

	b.endSpan(ctx, span, spanErr)

	var errs []error

	for _, failure := range metaErrs {
		errs = append(errs, &passError{err: failure, span: pass})
	}

	if err != nil {
		errs = append(errs, &passError{err: fmt.Errorf("connection %q: %w", b.connection, err), span: pass})
	}

	return errs
}

// settle runs the check of the cache that is due, after the refresh, and schedules the next poll again (the check moves
// the deadline of the cache).
func (b *segBinding) settle(ctx context.Context, now time.Time, env *pollEnv) {
	if b.accel == nil {
		return
	}

	// the poll of the binding stored its next wake already: it changes with the deadline of the cache only, and then it
	// is read at the time the check ended, not at the start of the pass that ran it
	if b.checkAccelerator(ctx, now, env) {
		b.next.Store(b.nextWake(env.now()))
	}
}

// refreshHeld reads the sets that the resolver holds whole when one is due, under a root span of its own. A failure is
// reported once while it lasts: the sets are tried again at each due time.
func (b *segBinding) refreshHeld(ctx context.Context, now time.Time, env *pollEnv) []error {
	if !b.holdsSets() {
		return nil
	}

	wait, due := b.res.HeldWait(now)
	if !due || wait > 0 {
		return nil
	}

	env.alive()

	spanName, spanOpts := tracing.Background(tracing.ComponentSegments, holdOperation)
	spanCtx, span := b.tracing.Tracer().Start(ctx, spanName, spanOpts...)
	pass := span.SpanContext()
	call, cancel := segment.WithBudget(spanCtx, b.pullTimeout)
	err := b.res.RefreshHeld(call, now, b.sizer, b.source)

	cancel()
	b.endSpan(ctx, span, err)

	if err == nil {
		b.holdErr.clear()

		return nil
	}

	if b.holdErr.repeats(err) {
		return nil
	}

	return []error{&passError{err: fmt.Errorf("connection %q: %w", b.connection, err), span: pass}}
}

// nextWake is the earliest pending deadline of the lookups and of the snapshot sets, and sooner for a set not loaded
// yet or a provider that is not checked yet.
func (b *segBinding) nextWake(now time.Time) int64 {
	next := int64(math.MaxInt64)

	if b.res != nil {
		if b.versioned {
			next = min(next, b.lookupNext.Load())
		}

		if b.metaLookups {
			next = min(next, b.metaNext.Load())
		}
	}

	if b.needsProbe() {
		next = min(next, now.Add(firstPollSpread).UnixNano())
	}

	// the deadline of a check that runs is due until it ends, and moves then: a pass for it would find the check running
	if b.accel != nil && !b.needsProbe() && !b.accelRunning.Load() {
		next = min(next, b.accelNext.Load())
	}

	if b.holdsSets() {
		if wait, ok := b.res.HeldWait(now); ok {
			next = min(next, now.Add(max(wait, 0)).UnixNano())
		}
	}

	if len(b.holders) > 0 {
		next = min(next, b.snapNext.Load())

		if !b.loaded() {
			next = min(next, now.Add(firstPollSpread).UnixNano())
		}
	}

	return next
}

// endSpan ends a span of the binding: it names the connection (a name of the bootstrap file) and, for a failure, sets
// the error status with a description that is no text of the error.
func (b *segBinding) endSpan(ctx context.Context, span trace.Span, err error) {
	if span.IsRecording() {
		span.SetAttributes(attribute.String("semaphore.segment.connection", b.connection))

		// a refresh cut because the relay stops is not an error
		if err != nil && ctx.Err() == nil {
			span.SetStatus(codes.Error, "segment store refresh failed")
		}
	}

	span.End()
}

// refreshMeta reads the metadata of the segments, one round trip for the connection, before the holders read their
// versions from it. A failure is reported once while it lasts; the holders go on with what was read before.
func (b *segBinding) refreshMeta(ctx context.Context) []error {
	if b.meta == nil {
		return nil
	}

	call, cancel := segment.WithBudget(ctx, b.pullTimeout)
	err := b.meta.RefreshMeta(call)

	cancel()

	b.inspectMeta(ctx, err)
	b.metaFailed = err != nil

	if err == nil {
		b.metaErr.clear()

		return nil
	}

	if b.metaErr.repeats(err) {
		return nil
	}

	return []error{fmt.Errorf("connection %q: %w", b.connection, err)}
}

func (b *segBinding) inspectMeta(ctx context.Context, refreshErr error) {
	b.inspectSegmentList(ctx, b.snapshots, false, refreshErr)
	b.inspectSegmentList(ctx, b.lookups, true, refreshErr)
}

func (b *segBinding) inspectSegmentList(
	ctx context.Context, names []string, isLookup bool, refreshErr error,
) {
	for _, name := range names {
		meta, ok := b.meta.MetaOf(name)
		if !ok {
			if refreshErr == nil {
				var empty segment.SDKMeta
				b.reportFormatState(ctx, name, &empty)
				b.reportMismatchState(ctx, name, &empty)

				if isLookup && b.res != nil {
					b.res.SetUnsupportedFormat(name, false)
				}
			}

			continue
		}

		if isLookup && b.res != nil {
			b.res.SetUnsupportedFormat(name, meta.FormatUnsupported)
		}

		b.reportFormatState(ctx, name, &meta)

		if !meta.Stale {
			b.reportMismatchState(ctx, name, &meta)
		}
	}
}

func (b *segBinding) reportFormatState(ctx context.Context, name string, meta *segment.SDKMeta) {
	var next string
	if meta.FormatUnsupported {
		next = meta.FormatLabel()
	}

	b.mu.Lock()
	prev := b.formatWarned[name]

	if prev == next {
		b.mu.Unlock()

		return
	}

	if next == "" {
		delete(b.formatWarned, name)
	} else {
		b.formatWarned[name] = next
	}

	b.mu.Unlock()

	if next != "" {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "a segment uses an unsupported metadata format",
			slog.String("connection", b.connection),
			slog.String("segment", name),
			slog.String("format", next),
			slog.Int("supportedFormat", segment.MetaFormat))

		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, "a segment metadata format is supported again",
		slog.String("connection", b.connection),
		slog.String("segment", name),
		slog.Int("supportedFormat", segment.MetaFormat))
}

func (b *segBinding) reportMismatchState(ctx context.Context, name string, meta *segment.SDKMeta) {
	if meta.FormatUnsupported || !meta.HasVersion() {
		b.mu.Lock()
		delete(b.mismatchWarned, name)
		b.mu.Unlock()

		return
	}

	sig := mismatchSignature(segmentMismatches(meta, b.expected[name]))

	b.mu.Lock()
	prev := b.mismatchWarned[name]

	if prev == sig {
		b.mu.Unlock()

		return
	}

	if sig == "" {
		delete(b.mismatchWarned, name)
	} else {
		b.mismatchWarned[name] = sig
	}

	b.mu.Unlock()

	if sig != "" {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "a segment writer setting differs from the relay configuration",
			slog.String("connection", b.connection),
			slog.String("segment", name),
			slog.String("mismatches", sig))

		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, "segment writer settings match the relay configuration again",
		slog.String("connection", b.connection),
		slog.String("segment", name))
}

// readThroughOwn points the holder of the segment at the provider of this binding. The holder is shared with the
// bindings of other generations, and only the provider of the binding that refreshes it has just read the metadata that
// gives the version, whichever binding bound the holder last.
func (b *segBinding) readThroughOwn(name string) {
	if swap := b.srcs[name]; swap != nil && b.ownSource != nil {
		swap.set(b.ownSource)
	}
}

// refreshHolders refreshes every holder, each under a deadline of its own.
func (b *segBinding) refreshHolders(ctx context.Context, env *pollEnv) []error {
	var errs []error

	for _, name := range b.snapshots {
		holder := b.holders[name]

		env.alive()

		if b.takeRefresh(name, holder, env) {
			continue
		}

		b.readThroughOwn(name)

		before, _ := holder.Held()

		call, cancel := segment.WithBudget(ctx, b.pullTimeout)
		err := holder.Refresh(call)

		cancel()

		if after, _ := holder.Held(); after != before && env.changed != nil {
			env.changed()
		}

		if env.share != nil {
			env.share.holders[holder] = true
		}

		class := holder.Status().LastError
		worked := err == nil || class == snapshot.ClassMissing

		b.refreshed(name, holder, worked, env.now()) // fresh from this holder's own refresh, not from the pass start

		if err != nil && class != snapshot.ClassMissing && class != b.lastClass[name] &&
			!errors.Is(err, segment.ErrUnsupportedFormat) {
			errs = append(errs, &holderError{name: name, class: class, err: err})
		}

		b.lastClass[name] = class

		if ctx.Err() != nil {
			break
		}
	}

	return errs
}

// takeRefresh takes over the outcome of the refresh that another binding of this pass did of the holder, if one did.
// A set that follows the metadata of the writer is refreshed by each binding, after it has read the metadata: the
// refresh that another binding did may have used an older read than the one this binding made. It is taken over when
// it worked and either there is no version (no metadata item: it pulled the members whole, so it is not done twice) or
// the read of this binding failed (its own refresh could only fail). One that failed is not taken over, as it may have
// failed on a read of the metadata that this binding has since made again.
func (b *segBinding) takeRefresh(name string, holder *snapshot.Holder, env *pollEnv) bool {
	if env.share == nil || !env.share.holders[holder] {
		return false
	}

	status := holder.Status()
	class := status.LastError
	worked := class == snapshot.ClassNone || class == snapshot.ClassMissing

	if b.sources[name] == VersionFromSDK && (!worked || status.Version != "" && !b.metaFailed) {
		return false
	}

	b.refreshed(name, holder, worked, env.now())
	b.lastClass[name] = class

	return true
}

// refreshed records the outcome of a refresh: a refresh that worked clears the overdue mark of the holder.
func (b *segBinding) refreshed(name string, holder *snapshot.Holder, worked bool, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if worked {
		b.lastOK[name] = now

		holder.SetOverdue(false)

		return
	}

	if b.lastOK[name].IsZero() {
		b.lastOK[name] = now
	}
}

// checkOverdue marks the holders whose set was not refreshed for longer than the bound: they answer STALE, whatever
// keeps them from being refreshed (a store that fails, a pass that hangs, a pass that never gets to them).
func (b *segBinding) checkOverdue(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for name, holder := range b.holders {
		last := b.lastOK[name]
		if last.IsZero() {
			b.lastOK[name] = now

			continue
		}

		if now.Sub(last) > overdueAfter*b.snapInterval {
			holder.SetOverdue(true)
		}
	}
}

// idle is called when no flag set of the served runtime uses the binding any more: nothing refreshes its sets, so they
// answer STALE if the binding is used again before a refresh worked.
func (b *segBinding) idle(live map[*snapshot.Holder]struct{}) {
	for _, holder := range b.holders {
		// a holder that a live binding took over is still refreshed there: only the others are retired
		if _, kept := live[holder]; !kept {
			holder.SetOverdue(true)
		}
	}

	// refreshed at once when it is used again, whatever its intervals said
	b.next.Store(0)
	b.lookupNext.Store(0)
	b.metaNext.Store(0)
	b.snapNext.Store(0)
}

// lookupFailing reports whether the lookups of the binding fail: the store failed the last call or a breaker is open.
func (b *segBinding) lookupFailing() bool {
	if b.res == nil {
		return false
	}

	if b.res.Health().Failure != "" {
		return true
	}

	segments := b.res.Status().Segments
	for name := range segments {
		if segments[name].Breaker == resolver.BreakerOpen {
			return true
		}
	}

	return false
}

// holderHealth counts the holders that were tried and are not a problem of their set alone, and among them the ones
// that fail because the store fails (not reached, a timeout, a version that cannot be read). A set that the store
// answered about (a key of the wrong type, a reply that is not the one of the command, a set over the limit) is not
// counted: one broken set is not a store that fails.
func (b *segBinding) holderHealth() (int, int) {
	var failing, total int

	for _, held := range b.holders {
		status := held.Status()

		switch status.LastError {
		case snapshot.ClassSet, snapshot.ClassTooLarge:
			continue
		case snapshot.ClassNone:
			if !status.Loaded {
				continue // not tried yet
			}
		case snapshot.ClassMissing:
		case snapshot.ClassVersion, snapshot.ClassRead, snapshot.ClassCanceled:
			failing++
		}

		total++
	}

	return failing, total
}

// connectionDown reports whether the store of a connection fails: its lookups fail, or every set that was tried fails
// to refresh because the store does (and at least one was tried).
func connectionDown(ctx context.Context, bindings []*segBinding) bool {
	// the answer of a store that panics while it is asked for its health is a connection that is down; the pass
	// goroutines that ask have no other recovery
	down := true

	perr := panicguard.Call(ctx, "segment connection health", func() { down = connectionFailing(bindings) })
	if perr != nil {
		return true
	}

	return down
}

// connectionFailing is [connectionDown] without the guard.
func connectionFailing(bindings []*segBinding) bool {
	var failing, total int

	for _, b := range bindings {
		if b.lookupFailing() {
			return true
		}

		f, t := b.holderHealth()
		failing, total = failing+f, total+t
	}

	return total > 0 && failing == total
}

// repeats tells whether err has the text of the failure noted last; if not, it notes err.
func (n *failureNote) repeats(err error) bool {
	text := err.Error()
	if text == n.text {
		return true
	}

	n.text = text

	return false
}

// clear forgets the failure: the step succeeded.
func (n *failureNote) clear() { n.text = "" }
