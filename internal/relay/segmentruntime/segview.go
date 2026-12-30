package segmentruntime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// DefaultPullTimeout is the deadline of the refresh of one snapshot segment, much longer than the poll interval: a big
// set may take longer than the interval to pull, and a slow set never takes the time of another.
const DefaultPullTimeout = time.Minute

// DefaultVersionInterval is how often the version key of a segment is polled when its definition gives no interval.
const DefaultVersionInterval = 5 * time.Second

// BoundDefinition is what a store needs to serve one dynamic segment.
type BoundDefinition struct {
	// Name is the name of the segment.
	Name string
	// Key is the key of the set, or the prefix of the member keys; empty means the default of the store.
	Key string
	// VersionKey is the key that holds the version of the segment, empty for none.
	VersionKey string
	// Layout is how the members are stored.
	Layout segment.Layout
	// Mode is how the segment is served; a store whose default layout depends on it (DynamoDB) reads it.
	Mode segment.Mode
	// Missing is what a segment that does not exist in the store means for this segment; empty means
	// [segment.MissingNotMember]. A store reads it for each segment, so segments that differ in it share one binding
	// and one call.
	Missing segment.MissingKey
	// MetaVersion is true for a segment (snapshot, or lookup with a cache) whose definition declares no version: a store
	// that reads the metadata of the segment writer (see [segment.MetaWatcher]) takes the version of the segment from it.
	MetaVersion bool
	// NoVersion is true when the definition declares no version at all (no key, no value): a store with a cache of its
	// own (see [segment.StoreCapabilities.MetaForUncached]) follows the metadata for such a segment even with no cache
	// of the relay.
	NoVersion bool
	// MaxIDBytes is the longest id, in bytes, that the relay looks up (segments.resolver.maxIdBytes); zero means the
	// default of the store. A store that has a limit of its own takes this one, so that the setting has one meaning.
	MaxIDBytes int
}

// Binding is what a connection serves for a set of definitions: the same three behaviours that a kind states in
// [segment.StoreCapabilities], here as live values. A nil field is a behaviour that the store cannot serve (a snapshot
// definition is not served without a Source, a version key needs a Versioner).
type Binding = segment.StoreCapabilities

// Binder gives a generation the providers of the process: one connection serves the definitions of any number
// of generations, and nothing here depends on a kind of store. Bind must not block and must not fail for a store that
// is down: the lookups of such a binding are Unknown until the store is back.
type Binder interface {
	// Bind returns the binding of the definitions on the named connection. A missing key of the store is read as each
	// definition says (BoundDefinition.Missing): the definitions of one connection are one binding whatever they say.
	Bind(connection string, defs []BoundDefinition) (*Binding, error)
}

// View is the dynamic segments of one generation of a flag set: each served definition is bound to the binding
// of its segments object (see [segBinding]), which every flag set and every generation that uses the object shares. The
// view is built off to the side with the flag set, swapped in with it and carried over by pointer while the flag set
// is. It holds no connection: dropping it releases what nothing else references.
type View struct {
	segment.NoCapabilities

	// tracing are the providers of that span; not enabled means the global tracer provider of the process.
	tracing tracing.Providers
	byName  map[string]*viewGroup
	// lookups is the one group that serves lookup segments, nil when two or more groups serve them or none: a view with
	// snapshot groups beside it still asks one resolver.
	lookups *viewGroup
	groups  []*viewGroup
	// traced is true when the relay exports traces: only then is the lookup step a span.
	traced bool
	// identity is true when the ids of the snapshot segments are looked up as they are written (no normalization): the
	// members then mean the same to a client that compares them itself.
	identity bool
	// maxID is the longest id that the relay looks up (segments.resolver.maxIdBytes).
	maxID int
}

// SnapshotMembers is the member set that a snapshot segment holds, as a client could compare it itself.
type SnapshotMembers struct {
	// Set is the held set, nil before the first pull (or while the segment is missing). The set is immutable: another
	// pull swaps in another pointer.
	Set *segment.MemberSet
	// MaxID is the longest id that the relay looks up: a longer id is never a member, whatever the set holds.
	MaxID int
	// Identity is true when the relay asks the set for the id as it is. False (the ids are normalized) means a client
	// cannot compare the members itself.
	Identity bool
}

// viewGroup is the segments of one binding that the flag set serves.
type viewGroup struct {
	bind      *segBinding
	lookups   []string
	snapshots []string
}

// Env is what a build needs to bind dynamic segments: the process-level binder, the resolver settings of the
// bootstrap file and the observer of the resolvers. The zero value serves no dynamic segment.
type Env struct {
	// Tracing are the providers of the span of the lookups, as values. Not enabled, the span comes from the global
	// tracer provider (what Traced always did).
	Tracing tracing.Providers
	// Logger (optional) writes the lines of the resolvers of the lookup segments, and the line about an id over
	// segments.resolver.maxIdBytes that a snapshot segment refuses.
	Logger *slog.Logger
	// Binder gives the providers. Nil means no dynamic segment is served.
	Binder Binder
	// Observer (optional) receives what the resolvers do; one value for the process.
	Observer resolver.Observer
	// ObserverFor (optional) gives the observer of the resolvers of one connection; it wins over Observer.
	ObserverFor func(connection string) resolver.Observer
	// Resolver holds the settings of the resolvers. Nil means the defaults.
	Resolver *bootstrap.SegmentResolver
	// LRU is segments.lru, the cache of the lookup segments. Nil means the defaults.
	LRU *flagspec.LRUSettings
	// gates holds the cap of each connection that has one, see [Env.gate].
	gates   map[string]*resolver.Gate
	gatesMu sync.Mutex
	// PullTimeout is the deadline of the refresh of one snapshot segment (the version read and the pull of the
	// members). Zero means [DefaultPullTimeout].
	PullTimeout time.Duration
	// Traced is true when the relay exports traces; the lookups of a request are then a span. Off, they cost nothing.
	Traced bool
}

// Failure is a dynamic segment that [Env.NewView] could not serve, and why. The segment stays unserved.
type Failure struct {
	// Err says why: the binder failed for the connection, or the binding refuses the definition.
	Err error
	// Name is the name of the segment.
	Name string
}

// normalized answers a snapshot segment for the id in either form it may be stored in: the normalised form (what the
// writer SDK and the CLI store, the one a lookup segment asks for, made with the same [resolver.NormalizeID]) and the
// form the caller sends (what a set that was loaded by hand holds). A member under either form is a member. Both asks
// are in memory. An id that names no member under the normalization (invalid UTF-8 or white space only) is not a
// member, as for a lookup segment.
type normalized struct {
	live segment.Live
	// observer counts the ids refused for their length; logger writes the line about them; oversize holds the time of
	// the last line of this segment; name is the segment.
	observer resolver.Observer
	logger   *slog.Logger
	oversize *resolver.OversizeLog
	name     string
	norm     resolver.Normalization
	// maxID is the longest id that is looked up (segments.resolver.maxIdBytes): a longer id can never be stored.
	maxID int
}

// either is a [segment.Live] that can ask for one id in two forms against one held set.
type either interface {
	AnswerEither(first, second string) (segment.State, segment.Status)
}

// batch is the lookups of one evaluation that go to one group: where they are in the whole, a copy of them for the
// call, what the call returned, and the call itself while it waits for its store.
type batch struct {
	err      error
	group    *viewGroup
	inflight *resolver.Inflight
	idx      []int
	sub      []segment.Lookup
}

// Wait is the clock seam of the watcher of the versions: it returns after d, or with the error of ctx when it ends
// first. Production waits on a timer; a test drives the ticks.
type Wait func(ctx context.Context, d time.Duration) error

// SnapshotMembers returns what the snapshot segment holds now, and false when the view has no snapshot segment of that
// name. It does not allocate and does not lock; it is nil safe.
func (v *View) SnapshotMembers(name string) (SnapshotMembers, bool) {
	if v == nil {
		return SnapshotMembers{}, false
	}

	for _, group := range v.groups {
		if !slices.Contains(group.snapshots, name) {
			continue
		}

		set, _ := group.bind.holders[name].Held()

		return SnapshotMembers{Set: set, MaxID: v.maxID, Identity: v.identity}, true
	}

	return SnapshotMembers{}, false
}

// Enabled reports whether the environment serves dynamic segments: it has a binder.
func (e *Env) Enabled() bool { return e != nil && e.Binder != nil }

func durationOr(p *bootstrap.Duration) time.Duration {
	if p == nil {
		return 0
	}

	return time.Duration(*p)
}

// durationOver is the duration that is written, or fallback when it is not.
func durationOver(written *flagspec.Duration, fallback time.Duration) time.Duration {
	if written == nil {
		return fallback
	}

	return written.Std()
}

func intOr(p *int) int {
	if p == nil {
		return 0
	}

	return *p
}

// NewView binds the named dynamic segments of a flag set: each name takes the binding of the segments object that
// defines it (caches maps a name to the [Cache] of that object), built once for the object and shared by every flag
// set and generation, so a flag set binds nothing of its own. The names are the served ones (dynamic, not rejected), in
// the order the failures should come back. A name that cannot be bound is a [Failure] and stays unserved. The view is
// nil when no name is served; the live map holds the holders of the snapshot segments, for the catalog.
func (e *Env) NewView(names []string, caches map[string]*Cache) (*View, map[string]segment.Live, []Failure) {
	var failures []Failure

	bindings := map[string]*segBinding{}

	for _, name := range names {
		b, err := caches[name].binding(name)
		if err != nil {
			failures = append(failures, Failure{Name: name, Err: err})

			continue
		}

		if refusal, refused := b.refused[name]; refused {
			failures = append(failures, Failure{Name: name, Err: refusal})

			continue
		}

		bindings[name] = b
	}

	view, live := newSegmentView(bindings)
	for name, held := range live {
		live[name] = e.newNormalized(name, held, bindings[name].connection)
	}

	if view != nil {
		view.traced = e.Traced
		view.tracing = e.Tracing
		view.identity = e.tuning(nil).Normalize != resolver.NormalizeTrimLower

		view.maxID = e.maxIDBytes()
		if view.maxID <= 0 {
			view.maxID = resolver.DefaultMaxIDBytes
		}
	}

	return view, live, failures
}

// Answer implements [segment.Live]. An id that names no member (invalid UTF-8, or empty after the normalization, and
// the empty id under trimLower) is not a member with a healthy status, whatever the state of the held set: the relay
// refuses it and the set is not asked. For any other id, a set that can answer both forms ([either], the snapshot
// holder) answers them from one generation. It does not allocate for an id that the normalization leaves as it is.
func (n *normalized) Answer(id string) (segment.State, segment.Status) {
	key, ok, tooLong := resolver.KeyWithin(n.norm, id, n.maxID)
	if tooLong {
		return n.oversized(len(id))
	}

	if !ok || key == "" && (id != "" || n.norm == resolver.NormalizeTrimLower) {
		return segment.NotMember, segment.StatusHealthy
	}

	if key == id {
		return n.live.Answer(id)
	}

	if both, can := n.live.(either); can {
		return both.AnswerEither(key, id)
	}

	state, status := n.live.Answer(key)
	if state != segment.NotMember {
		return state, status
	}

	return n.live.Answer(id)
}

// oversized answers an id over the limit: not a member with a healthy status (the writer refuses such an id, so it can
// never be stored, and the set is not asked), counted by the observer of the connection and noted in the log at most
// once an interval. The line never carries the id.
func (n *normalized) oversized(length int) (segment.State, segment.Status) {
	if n.observer != nil {
		n.observer.ObserveCall(resolver.CallObservation{Lookups: 1, Oversized: 1})
	}

	if n.oversize.Due() {
		n.oversize.Write(context.Background(), nilguard.LoggerOrDiscard(n.logger), n.name, length, n.maxID)
	}

	return segment.NotMember, segment.StatusHealthy
}

// newNormalized wraps the held set of a snapshot segment of a connection.
func (e *Env) newNormalized(name string, held segment.Live, connection string) *normalized {
	observer := e.Observer
	if e.ObserverFor != nil {
		observer = e.ObserverFor(connection)
	}

	maxID := e.maxIDBytes()
	if maxID <= 0 {
		maxID = resolver.DefaultMaxIDBytes
	}

	return &normalized{
		live: held, norm: e.tuning(nil).Normalize, observer: observer, logger: e.Logger,
		oversize: &resolver.OversizeLog{}, name: name, maxID: maxID,
	}
}

func (e *Env) options(connection string) *resolver.Options {
	opts := &resolver.Options{Observer: e.Observer, Connection: connection, LineContext: e.lineContext}
	if e.ObserverFor != nil {
		opts.Observer = e.ObserverFor(connection)
	}

	if e.Resolver == nil {
		return opts
	}

	r := e.Resolver
	opts.CallTimeout = durationOr(r.CallTimeout)
	opts.ShutdownGrace = durationOr(r.ShutdownGrace)
	opts.MaxOverdue = intOr(r.MaxOverdue)
	opts.MaxIDBytes = intOr(r.MaxIDBytes)
	opts.Default = e.tuning(nil)

	if limit := r.Default.Concurrency.Limit; limit != nil {
		opts.Gate = e.gate(connection, *limit)
	}

	return opts
}

// gate returns the gate of the connection, one for all its resolvers whatever flag set or generation asked for them,
// and nil with no cap. The limit comes from the bootstrap file, so it is the same for every call.
func (e *Env) gate(connection string, limit int) *resolver.Gate {
	e.gatesMu.Lock()
	defer e.gatesMu.Unlock()

	if gate := e.gates[connection]; gate != nil {
		return gate
	}

	if e.gates == nil {
		e.gates = map[string]*resolver.Gate{}
	}

	gate := resolver.NewGate(connection, limit)
	e.gates[connection] = gate

	return gate
}

// lineContext gives the lines of a resolver the logger of the segments: a request context carries none, and the
// shared call of a resolver runs on such a context.
func (e *Env) lineContext(ctx context.Context) context.Context { return logctx.With(ctx, e.Logger) }

// tuning is the settings of a segment. Each cache key comes from the lru of the definition, then segments.lru, then the
// built-in default; `enabled: false` on the definition turns the cache of the segment off. The normalization is the
// process default, and so is the breaker unless the definition overrides it (see [applyBreaker]).
func (e *Env) tuning(lru *flagspec.SegmentLRU) resolver.SegmentOptions {
	var out resolver.SegmentOptions

	if e.Resolver != nil {
		def := &e.Resolver.Default
		out.Normalize = resolver.Normalization(def.Normalize)
		applyBreaker(&out, &def.Breaker)
	}

	if e.LRU != nil {
		applyLRU(&out, e.LRU)
	}

	if lru == nil {
		return out
	}

	out.NoCache = lru.Disabled()
	applyLRU(&out, &lru.LRUSettings)

	return out
}

// applyBreaker puts the keys that settings writes over the breaker settings of out.
func applyBreaker(out *resolver.SegmentOptions, settings *flagspec.BreakerSettings) {
	out.BreakerCooldown = durationOver(settings.Cooldown, out.BreakerCooldown)

	if settings.Failures != nil {
		out.BreakerFailures = *settings.Failures
	}

	if settings.Enabled != nil {
		out.NoBreaker = !*settings.Enabled
	}
}

// applyLRU puts the keys that settings writes over the cache settings of out (the definitions were validated).
func applyLRU(out *resolver.SegmentOptions, settings *flagspec.LRUSettings) {
	out.TTL = durationOver(settings.TTL, out.TTL)
	out.NegativeTTL = durationOver(settings.NegativeTTL, out.NegativeTTL)

	if settings.MaxEntries != nil {
		out.MaxEntries = *settings.MaxEntries
	}

	if settings.Shards != nil {
		out.Shards = *settings.Shards
	}
}

// newSegmentView groups the served names of a flag set by binding. The names that have no binding are returned as
// errors by name; they stay unserved. The live answers of the snapshot segments are returned for the catalog.
func newSegmentView(bindings map[string]*segBinding) (*View, map[string]segment.Live) {
	byBinding := map[*segBinding]*viewGroup{}
	view := &View{byName: map[string]*viewGroup{}}
	live := map[string]segment.Live{}

	for name, b := range bindings {
		group := byBinding[b]
		if group == nil {
			group = &viewGroup{bind: b}
			byBinding[b] = group
			view.groups = append(view.groups, group)
		}

		if holder, ok := b.holders[name]; ok {
			group.snapshots = append(group.snapshots, name)
			live[name] = holder

			continue
		}

		group.lookups = append(group.lookups, name)
		view.byName[name] = group
	}

	slices.SortFunc(view.groups, func(a, b *viewGroup) int {
		if a.bind.connection != b.bind.connection {
			return compareStrings(a.bind.connection, b.bind.connection)
		}

		return compareStrings(a.first(), b.first())
	})

	for _, group := range view.groups {
		slices.Sort(group.lookups)
		slices.Sort(group.snapshots)
	}

	if len(view.groups) == 0 {
		return nil, nil
	}

	if only := lookupGroups(view.groups); len(only) == 1 {
		view.lookups = only[0]
	}

	return view, live
}

// lookupGroups is the groups that serve lookup segments.
func lookupGroups(groups []*viewGroup) []*viewGroup {
	return slices.DeleteFunc(slices.Clone(groups), func(g *viewGroup) bool { return len(g.lookups) == 0 })
}

func (g *viewGroup) first() string {
	names := slices.Concat(g.lookups, g.snapshots)
	if len(names) == 0 {
		return ""
	}

	return slices.Min(names)
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

// pollInterval is how often the version key of a definition is read: its own interval, and the default only for a
// definition that gives none.
func pollInterval(def *flagspec.SegmentDefinition) time.Duration {
	parsed, err := time.ParseDuration(versionOf(def).Interval)
	if err == nil && parsed > 0 {
		return parsed
	}

	return DefaultVersionInterval
}

func versionOf(def *flagspec.SegmentDefinition) *flagspec.SegmentVersion {
	if def.Version == nil {
		return &flagspec.SegmentVersion{}
	}

	return def.Version
}

func versionKey(def *flagspec.SegmentDefinition) string { return versionOf(def).Key }

// followsMeta reports whether a definition takes its version from the metadata of the segment writer, on a store that
// reads it: a segment that declares no version. A lookup segment that has no cache has nothing for a version to drop,
// so it does not follow.
func followsMeta(def *flagspec.SegmentDefinition, noCache bool) bool {
	if declaresVersion(def) {
		return false
	}

	return isSnapshot(def) || !noCache
}

// declaresVersion reports whether the definition says where its version is: a key or a value.
func declaresVersion(def *flagspec.SegmentDefinition) bool {
	version := versionOf(def)

	return version.Key != "" || version.Value != ""
}

// Serves reports whether the view answers the segment.
func (v *View) Serves(name string) bool {
	if v == nil {
		return false
	}

	_, ok := v.byName[name]

	return ok
}

// Contains implements [segment.Provider]: the lookups go to the resolver of their segment, one call for each
// connection that they reach. A lookup of a segment the view does not serve stays Unknown.
func (v *View) Contains(ctx context.Context, lookups []segment.Lookup) error {
	if v == nil || len(lookups) == 0 {
		return nil
	}

	if v.lookups != nil && v.serveAll(lookups) {
		err := v.lookups.bind.res.Contains(ctx, lookups)
		if err != nil {
			return fmt.Errorf("segment lookups: %w", err)
		}

		return nil
	}

	calls := batches(v, lookups)

	switch len(calls) {
	case 0:
		return nil
	case 1:
		calls[0].err = calls[0].group.bind.res.Contains(ctx, calls[0].sub)
	default:
		containsAll(ctx, calls)
	}

	var errs []error

	for pos := range calls {
		if calls[pos].err != nil {
			errs = append(errs, calls[pos].err)
		}

		for k, i := range calls[pos].idx {
			lookups[i].State = calls[pos].sub[k].State
			lookups[i].Absent = calls[pos].sub[k].Absent
		}
	}

	return errors.Join(errs...)
}

// containsAll asks the connections of one evaluation at the same time and waits for all of them: the wait is the
// longest of them, not the sum. Every group first answers from its cache and starts its call to the store (on the
// calling goroutine: a cache hit costs no goroutine), then the calls that wait for a store are waited for: the first
// on the calling goroutine, each other one on a goroutine of its own. With fewer than two such calls no goroutine
// starts. A panic of a store client is the error of its batch, so the wait is always released. Each goroutine writes
// only its own batch.
func containsAll(ctx context.Context, batches []batch) {
	waiting := 0

	for pos := range batches {
		one := &batches[pos]

		one.inflight, one.err = one.group.bind.res.Begin(ctx, one.sub)
		if one.inflight != nil {
			waiting++
		}
	}

	switch waiting {
	case 0:
	case 1:
		for pos := range batches {
			if batches[pos].inflight != nil {
				waitOne(ctx, &batches[pos])
			}
		}
	default:
		waitAll(ctx, batches)
	}
}

// waitAll waits for the calls that wait for a store: the first on the calling goroutine, each other on its own.
func waitAll(ctx context.Context, batches []batch) {
	var wg sync.WaitGroup

	first := -1

	for pos := range batches {
		one := &batches[pos]
		if one.inflight == nil {
			continue
		}

		if first < 0 {
			first = pos

			continue
		}

		wg.Go(func() { waitOne(ctx, one) })
	}

	waitOne(ctx, &batches[first])
	wg.Wait()
}

func waitOne(ctx context.Context, one *batch) {
	err := panicguard.Call(ctx, "segment lookups", func() {
		one.err = one.inflight.Wait(ctx)
	})
	if err != nil {
		one.err = err
	}
}

// Health returns the number of served segments that are healthy, then the number whose store failed on the last call,
// whose breaker is open, or whose metadata specifies an unsupported format.
func (v *View) Health() (int, int) {
	if v == nil {
		return 0, 0
	}

	var healthy, storeError int

	for _, group := range v.groups {
		if res := group.bind.res; res != nil {
			status := res.Status()
			failing := res.Health().Failure != ""

			for _, name := range group.lookups {
				seg := status.Segments[name]
				if failing || seg.Breaker == resolver.BreakerOpen || seg.UnsupportedFormat {
					storeError++
				} else {
					healthy++
				}
			}
		}

		for _, name := range group.snapshots {
			if _, answer := group.bind.holders[name].Answer(""); answer == segment.StatusHealthy {
				healthy++
			} else {
				storeError++
			}
		}
	}

	return healthy, storeError
}

// LookupStatus returns the state of each served lookup segment: the settings of its cache as it runs (the effective
// number of shards, whether it is off), its breaker and its counters.
func (v *View) LookupStatus() map[string]resolver.SegmentStatus {
	out := map[string]resolver.SegmentStatus{}

	if v == nil {
		return out
	}

	for _, group := range v.groups {
		if group.bind.res == nil {
			continue
		}

		status := group.bind.res.Status()

		for _, name := range group.lookups {
			out[name] = status.Segments[name]
		}
	}

	return out
}

// LookupVersionSources returns where the version of each served lookup segment that has one comes from: "key" for a
// declared version key, "sdk" for the metadata of the segment writer. A segment with neither is left out. It calls no
// store.
func (v *View) LookupVersionSources() map[string]VersionSource {
	var out map[string]VersionSource

	if v == nil {
		return out
	}

	for _, group := range v.groups {
		for _, name := range group.lookups {
			source := group.bind.lookupSource(name)
			if source == "" {
				continue
			}

			if out == nil {
				out = map[string]VersionSource{}
			}

			out[name] = source
		}
	}

	return out
}

// Connections returns the names of the connections that the view uses, sorted.
func (v *View) Connections() []string {
	if v == nil {
		return nil
	}

	var names []string

	for _, group := range v.groups {
		if !slices.Contains(names, group.bind.connection) {
			names = append(names, group.bind.connection)
		}
	}

	slices.Sort(names)

	return names
}

// serveAll reports whether the view serves the segment of every lookup. It does not allocate.
func (v *View) serveAll(lookups []segment.Lookup) bool {
	for i := range lookups {
		if _, ok := v.byName[lookups[i].Segment]; !ok {
			return false
		}
	}

	return true
}

// batches splits the lookups by group, in the order of the groups. A lookup of a segment the view does not serve
// is left out and stays Unknown.
func batches(view *View, lookups []segment.Lookup) []batch {
	parts := make(map[*viewGroup][]int, len(view.groups))

	for i := range lookups {
		if group := view.byName[lookups[i].Segment]; group != nil {
			parts[group] = append(parts[group], i)
		}
	}

	out := make([]batch, 0, len(view.groups))

	for _, group := range view.groups {
		idx := parts[group]
		if len(idx) == 0 {
			continue
		}

		sub := make([]segment.Lookup, len(idx))
		for k, i := range idx {
			sub[k] = lookups[i]
		}

		out = append(out, batch{group: group, idx: idx, sub: sub})
	}

	return out
}
