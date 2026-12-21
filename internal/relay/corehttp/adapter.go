package corehttp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// configTagPrefix starts the tag of a configuration: it is not the form of the tag of a body.
const configTagPrefix = "cfg-"

// hexBase is the base of the digits of a configuration tag.
const hexBase = 16

// The errors of the lookup of a flag set. The texts are part of the contract: the handlers answer
// them in the body of the 400 of a key that has no flag set.
var (
	errNoAPIKey        = errors.New("no API key provided")
	errFlagSetNotFound = service.ErrFlagSetNotFound
)

var (
	_ service.FlagSetResolver = (*Adapter)(nil)
	_ service.KeySource       = (*Adapter)(nil)
	_ service.Refresher       = (*Adapter)(nil)
)

var _ service.PublicScope = (*view)(nil)

var (
	_ service.UsageCounter     = (*view)(nil)
	_ service.FlagSet          = (*view)(nil)
	_ service.EventAcceptor    = (*view)(nil)
	_ service.FlagChanger      = (*view)(nil)
	_ service.FlagChangeTagger = (*view)(nil)
	_ service.FlagChangeBodier = (*view)(nil)
	_ service.ConfigTagger     = (*view)(nil)
	_ service.ConfigBodier     = (*view)(nil)
	_ service.SegmentUser      = (*view)(nil)
	_ service.ConfigVersioned  = (*view)(nil)
	_ service.EvaluationTagger = (*view)(nil)
	_ service.OrderedEvaluator = (*view)(nil)
	_ service.FlagCounter      = (*view)(nil)
	_ service.SpanAttributer   = (*view)(nil)
)

// Source is what the adapter needs of a core.
type Source interface {
	// Holder returns the holder of the current runtime.
	Holder() *flagruntime.Holder
	// Evaluator returns the evaluator of the flag sets.
	Evaluator() *flagruntime.Evaluator
	// StatusSource is the status of the core, for the probes, /info and the metrics, and its work.
	StatusSource
	// Collect hands a feature event to the exporters.
	Collect(event events.Event) bool
	// CollectClient hands an event that a client chose in every field (the data collector) to the exporters.
	CollectClient(event events.Event) bool
	// DropNotPublic counts events refused for a flag that is not public.
	DropNotPublic(count int)
	// Refresh looks at the sources now.
	Refresh(ctx context.Context) (relaycore.RefreshResult, error)
	// RefreshFlagSet looks at the sources of one flag set now.
	RefreshFlagSet(ctx context.Context, flagSet string) (relaycore.RefreshResult, error)
}

// Adapter implements the seam of the HTTP layer on a core: it finds the flag set of an API key in the current runtime
// and evaluates against it. It is safe for concurrent use and owns no goroutine.
type Adapter struct {
	holder  *flagruntime.Holder
	eval    *flagruntime.Evaluator
	collect func(events.Event) bool
	// collectClient is collect for the events of the data collector.
	collectClient func(events.Event) bool
	drop          func(int)
	refresh       func(context.Context) (relaycore.RefreshResult, error)
	refreshSet    func(context.Context, string) (relaycore.RefreshResult, error)
	// table is the flag set views of the runtime that was last served: a view is made once per flag set, so
	// resolving a key does not allocate.
	table atomic.Pointer[viewTable]
	// metrics, when set, are what the views count their evaluations on, see [Adapter.CountWith]; guarded by rebuild.
	metrics *metric.Metrics
	// spans is the set of the span attributes of the bootstrap, see [Adapter.SpanAttributesWith]; guarded by rebuild.
	spans *spanattr.Set
	// base are the lists that spans was resolved from; guarded by rebuild.
	base *spanattr.AttributeLists
	// refusals are the header names that the operator refuses besides the built-in ones; guarded by rebuild.
	refusals *spanattr.Refusals
	// ledger, when set, is what the views count the answers that hold their flags on, see [Adapter.UsageWith];
	// guarded by rebuild.
	ledger *usage.Ledger
	// rebuild makes the requests that meet a new runtime at the same time build its views once.
	rebuild sync.Mutex
}

// viewTable holds the views of the flag sets of one runtime.
type viewTable struct {
	rt    *flagruntime.Runtime
	views map[*flagruntime.FlagSet]*view
}

// view is the flag set of one runtime, the handlers read from.
type view struct {
	// date is the configuration date of the runtime the view was made for: read with the flag set and its ETag from
	// that one runtime, never from a newer one.
	date    time.Time
	adapter *Adapter
	set     *flagruntime.FlagSet
	// series are the series of the flags of the flag set, held from the moment the view is kept in the table until
	// the table drops it; nil before and without metrics.
	series atomic.Pointer[metric.FlagSeries]
	// spans are the span attributes of the flags, resolved when the view was made; nil when none is configured.
	spans atomic.Pointer[spanTable]
	// usage are the usage counters of the flags of the flag set, held like the series; nil before and without a ledger.
	usage atomic.Pointer[usage.Set]
	// snapshot is the snapshot of the swap that made the view: the one that rebuilt the flag set.
	snapshot uint64
}

// viewsByName finds the views of the table that a reload replaces by the name of their flag set. The index is made
// by the first lookup (one map for the views of the table) and never when no new view needs one: a reload that keeps
// every flag set as it was has no new view, and costs nothing here.
type viewsByName struct {
	table  *viewTable
	byName map[string]*view
}

// adminKeyError is the error of a flag set lookup with an admin key. Its text is the message of the answer (pinned
// by the fixtures), so it is not prefixed; it keeps the inner error for [errors.Is] with [service.ErrAdminKey].
type adminKeyError struct{ err error }

// NewAdapter returns the adapter of a core.
func NewAdapter(src Source) *Adapter {
	adapter := &Adapter{
		holder:        src.Holder(),
		eval:          src.Evaluator(),
		collect:       src.Collect,
		collectClient: src.CollectClient,
		drop:          src.DropNotPublic,
		refresh:       src.Refresh,
		refreshSet:    src.RefreshFlagSet,
	}

	// the views of a runtime are made when it is stored, not by the first request that keys into it: until then the
	// table would hold the previous runtime, with its flag sets, for the time between a refresh and that request.
	// The function is registered first and the table made after, from the runtime that is current at that moment: a
	// store before the registration is the runtime the table is made from, and a store after it reaches the function.
	// The adapter lives as long as the holder of its core and the holder has no way to unregister, so it is never
	// released earlier (no code closes an adapter; the adapters of the tests live with their core).
	adapter.holder.OnStore(func(stored *flagruntime.Runtime) { adapter.views(stored) })
	adapter.views(adapter.holder.Load())

	return adapter
}

// Capabilities implements [service.FlagSetResolver]: the adapter polls the flag sources on request.
func (a *Adapter) Capabilities() service.ResolverCapabilities {
	return service.ResolverCapabilities{Refresher: a}
}

// CountWith makes the views count the evaluations of their flags on the series of the metrics, resolved when a view
// is made (see [metric.FlagSeries]): a view of a runtime that is no longer the current one keeps none. Without it, or
// for a flag the view does not hold, the handlers count by flag name.
func (a *Adapter) CountWith(metrics *metric.Metrics) {
	a.rebuild.Lock()
	defer a.rebuild.Unlock()

	a.metrics = metrics

	for _, held := range a.table.Load().viewsOf() {
		held.attach(metrics, nil)
	}
}

// SpanAttributesWith sets the span attributes of the bootstrap configuration (nil: none): the views resolve, when they
// are made, the set of each flag, that is these entries and the ones the flag adds.
func (a *Adapter) SpanAttributesWith(base *spanattr.AttributeLists, refusals *spanattr.Refusals) {
	a.rebuild.Lock()
	defer a.rebuild.Unlock()

	a.base, a.refusals = base, refusals
	a.spans = spanattr.Resolve(base, nil, refusals)

	for _, held := range a.table.Load().viewsOf() {
		held.spans.Store(resolveSpans(held.set, a.base, a.refusals, a.spans))
	}
}

// UsageWith makes the views count the answers that hold their flags on the ledger, on counters resolved when a view is
// made (see [usage.Set]): the usage records of the exporters are made from them. Without it the views count nothing.
func (a *Adapter) UsageWith(ledger *usage.Ledger) {
	a.rebuild.Lock()
	defer a.rebuild.Unlock()

	a.ledger = ledger

	for _, held := range a.table.Load().viewsOf() {
		held.attachUsage(ledger, nil)
	}
}

// viewOf returns the view of a flag set of the table; a nil table has none.
func (t *viewTable) viewOf(set *flagruntime.FlagSet) (*view, bool) {
	if t == nil {
		return nil, false
	}

	found, ok := t.views[set]

	return found, ok
}

// FlagSet returns the flag set of the API key.
//
//nolint:ireturn // the seam of the HTTP layer: the core adapter and the engine clients of the tests are implementations
func (a *Adapter) FlagSet(apiKey string) (service.FlagSet, error) {
	found, err := a.lookup(apiKey)
	if err != nil {
		return nil, err
	}

	return found, nil
}

// FlagSetName returns the name of the flag set of the API key.
func (a *Adapter) FlagSetName(apiKey string) (string, error) {
	found, err := a.lookup(apiKey)
	if err != nil {
		return "", err
	}

	return found.set.Name, nil
}

// IsDefaultFlagSet is false: a core always routes the keys to flag sets.
func (*Adapter) IsDefaultFlagSet() bool { return false }

// AuthenticationEnabled is true: a request needs a key, or else the generation has public flags.
func (*Adapter) AuthenticationEnabled() bool { return true }

// KeyExists reports whether the key is a flag set key or an admin key.
func (a *Adapter) KeyExists(apiKey string) bool {
	_, route := a.holder.Load().Route(apiKey)

	return route != flagruntime.RouteUnknown
}

// AdminKeyExists reports whether the key is an admin key.
func (a *Adapter) AdminKeyExists(apiKey string) bool {
	_, route := a.holder.Load().Route(apiKey)

	return route == flagruntime.RouteAdmin
}

// MaxKeyLen returns the length of the longest configured API key, or 0 when no key is configured.
func (a *Adapter) MaxKeyLen() int {
	return a.holder.Load().MaxKeyLen()
}

// Refresh looks at the sources now, through the loop of the schedule.
func (a *Adapter) Refresh(ctx context.Context) (service.RefreshOutcome, error) {
	result, err := a.refresh(ctx)

	return outcomeOf(&result, err)
}

// RefreshFlagSet looks at the sources of the flag set now (the public flag set is [flagruntime.PublicName]), through
// the loop of the schedule: the sources of other flag sets are left as they are.
func (a *Adapter) RefreshFlagSet(ctx context.Context, flagSet string) (service.RefreshOutcome, error) {
	result, err := a.refreshSet(ctx, flagSet)

	return outcomeOf(&result, err)
}

func outcomeOf(result *relaycore.RefreshResult, err error) (service.RefreshOutcome, error) {
	if err != nil {
		if errors.Is(err, service.ErrNotPolling) {
			return service.RefreshOutcome{}, fmt.Errorf("%w: %w", service.ErrNotPolling, err)
		}

		return service.RefreshOutcome{}, fmt.Errorf("refreshing: %w", err)
	}

	return service.RefreshOutcome{
		Result: result.Poll.Result, Reason: result.Poll.Reason, Generation: result.Poll.Generation,
		Changed: result.Poll.Changed, Applied: result.Engine.Outcome != flagruntime.OutcomeRejected,
		AppliedGeneration: result.Running, Rejection: rejection(&result.Engine),
	}, nil
}

// FlagKeys returns the sorted keys of the flags of the flag set of the current runtime, and false when no flag set has
// the name.
func (a *Adapter) FlagKeys(flagSet string) ([]string, bool) {
	found, ok := a.holder.Load().FlagSetByName(flagSet)
	if !ok {
		return nil, false
	}

	return slices.Sorted(maps.Keys(found.Flags)), true
}

// views returns the views of the flag sets of the runtime, and whether the runtime is the one that is live. A flag set
// that did not change keeps its pointer across the generations, so its view is reused. The table is made when the
// runtime is stored (see [NewAdapter]) and a request finds it ready. A runtime that was replaced after the caller
// loaded it has no views: the table never goes back to a runtime that was replaced, and views that no table keeps would
// have no counters, so the caller loads the runtime again.
func (a *Adapter) views(current *flagruntime.Runtime) (map[*flagruntime.FlagSet]*view, bool) {
	prev := a.table.Load()
	if prev != nil && prev.rt == current {
		return prev.views, true
	}

	a.rebuild.Lock()
	defer a.rebuild.Unlock()

	prev = a.table.Load()
	if prev != nil && prev.rt == current {
		return prev.views, true
	}

	if a.holder.Load() != current {
		return nil, false
	}

	views := a.makeViews(prev, current)

	// the series of the new views are held before those of the views that go: a flag that stays keeps its series
	before := &viewsByName{table: prev}

	for _, made := range views {
		made.attach(a.metrics, before)
		made.attachUsage(a.ledger, before)
	}

	a.table.Store(&viewTable{rt: current, views: views})
	prev.releaseUnlessIn(views)

	return views, true
}

// viewsOf returns the views of the table; a nil table has none.
func (t *viewTable) viewsOf() map[*flagruntime.FlagSet]*view {
	if t == nil {
		return nil
	}

	return t.views
}

// releaseUnlessIn gives back the series of the views of the table that the next table does not hold.
func (t *viewTable) releaseUnlessIn(next map[*flagruntime.FlagSet]*view) {
	if t == nil {
		return
	}

	kept := make(map[*metric.FlagSeries]struct{}, len(next))
	keptUsage := make(map[*usage.Set]struct{}, len(next))

	for _, held := range next {
		kept[held.series.Load()] = struct{}{}
		keptUsage[held.usage.Load()] = struct{}{}
	}

	for _, old := range t.views {
		if _, stays := kept[old.series.Load()]; !stays {
			old.series.Load().Release()
		}

		if _, stays := keptUsage[old.usage.Load()]; !stays {
			old.usage.Load().Release()
		}
	}
}

// makeViews makes the views of the flag sets of a runtime, reusing those of the table that was held before.
func (a *Adapter) makeViews(prev *viewTable, current *flagruntime.Runtime) map[*flagruntime.FlagSet]*view {
	views := make(map[*flagruntime.FlagSet]*view, len(current.FlagSets))

	for _, set := range current.FlagSets {
		if old, reused := prev.viewOf(set); reused && old.date.Equal(set.ModifiedAt) {
			views[set] = old

			continue
		}

		views[set] = a.newView(set, current.Snapshot)
	}

	if public := current.Public; public != nil {
		if old, reused := prev.viewOf(public); reused && old.date.Equal(public.ModifiedAt) {
			views[public] = old
		} else {
			views[public] = a.newView(public, current.Snapshot)
		}
	}

	return views
}

// newView makes the view of a flag set, with the span attributes of its flags resolved once, here.
func (a *Adapter) newView(set *flagruntime.FlagSet, snapshot uint64) *view {
	made := &view{adapter: a, set: set, date: set.ModifiedAt, snapshot: snapshot}
	made.spans.Store(resolveSpans(set, a.base, a.refusals, a.spans))

	return made
}

// lookup routes a key to the view of its flag set. A flag set that is known but not loaded (pending) is routed too:
// it serves no flags. An admin key, an unknown key and an empty key have no flag set.
//
// The loop is not bounded: an iteration happens only when a swap completed since the load before it, and only the
// engine goroutine swaps, once per reconcile round (seconds apart at the fastest). Nothing was served or counted in an
// iteration that goes round again, so no count is lost by it.
func (a *Adapter) lookup(apiKey string) (*view, error) {
	for {
		current := a.holder.Load()

		// no key: only the public flag set serves the request. A key that is given never comes to it.
		if apiKey == "" && current.Public == nil {
			return nil, errNoAPIKey
		}

		set, route := current.Route(apiKey)
		if route == flagruntime.RouteAdmin {
			return nil, adminKeyError{service.NewAdminKeyError(errFlagSetNotFound.Error())}
		}

		if route != flagruntime.RouteFlagSet && route != flagruntime.RoutePending {
			return nil, errFlagSetNotFound
		}

		views, live := a.views(current)
		if !live {
			// a swap replaced the runtime after it was loaded and nothing was served from it yet: route again in the
			// new one, so every answer is counted on the counters of a table
			continue
		}

		found, ok := views[set]
		if !ok {
			return nil, errFlagSetNotFound
		}

		return found, nil
	}
}

// CountEvaluation implements [service.FlagCounter].
func (v *view) CountEvaluation(flagKey string) bool { return v.series.Load().CountEvaluation(flagKey) }

// CountBulk implements [service.FlagCounter].
func (v *view) CountBulk(flagKey string) bool { return v.series.Load().CountBulk(flagKey) }

// CountUsage implements [service.UsageCounter].
func (v *view) CountUsage(flagKey string) { v.usage.Load().Count(flagKey) }

// CountUsageList implements [service.UsageCounter].
func (v *view) CountUsageList(flagKeys []string) { v.usage.Load().CountList(flagKeys) }

// RefreshName implements [service.RefreshScoped]: the flag set is refreshed through its own name.
func (v *view) RefreshName() string { return v.set.Name }

// Capabilities implements [service.FlagSet]: the view has every optional behaviour of a flag set.
func (v *view) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{
		Public: v, Segments: v, Versioned: v, Events: v, Changes: v, ChangeTags: v, ChangeBodies: v,
		ConfigTags: v, ConfigBodies: v, Tagger: v, Values: v, Ordered: v, Counters: v, Spans: v, Usage: v,
		Refresh: v,
	}
}

// RawVariation evaluates one flag.
func (v *view) RawVariation(
	ctx context.Context, flagKey string, evalCtx ffcontext.Context, defaultValue any,
) (model.RawVarResult, error) {
	res, err := v.adapter.eval.RawVariation(ctx, v.set, flagKey, evalCtx, defaultValue)
	if err != nil {
		return res, fmt.Errorf("evaluate flag: %w", err)
	}

	return res, nil
}

// GetFlagStates evaluates the listed flags.
func (v *view) GetFlagStates(
	ctx context.Context, evalCtx ffcontext.Context, flagsToEvaluate []string,
) flagstate.AllFlags {
	return v.adapter.eval.GetFlagStates(ctx, v.set, evalCtx, flagsToEvaluate)
}

// AllFlagsState evaluates every flag.
func (v *view) AllFlagsState(ctx context.Context, evalCtx ffcontext.Context) flagstate.AllFlags {
	return v.adapter.eval.AllFlagsState(ctx, v.set, evalCtx)
}

// EachFlagState evaluates the listed flags, in ascending key order.
func (v *view) EachFlagState(
	ctx context.Context, evalCtx ffcontext.Context, flagsToEvaluate []string, visit service.StateVisitor,
) {
	v.adapter.eval.EachFlagState(ctx, v.set, evalCtx, flagsToEvaluate, visit)
}

// EvaluationIdentity is the identity of the bulk evaluation of the listed flags, and whether it can be tagged before it
// runs.
func (v *view) EvaluationIdentity(flagsToEvaluate []string) (service.EvaluationIdentity, bool) {
	tag, ok := v.adapter.eval.PreTag(v.set, flagsToEvaluate)
	if !ok {
		return service.EvaluationIdentity{}, false
	}

	return service.EvaluationIdentity{
		Name: tag.Name, State: string(tag.State), Content: tag.Content, Enrichment: tag.Enrichment, Flags: tag.Flags,
	}, true
}

// FlagSegments returns the segments that the rules of a flag use and whether one is dynamic.
func (v *view) FlagSegments(flagKey string) ([]string, bool) {
	return v.set.SegmentUse(flagKey)
}

// FlagInProcess returns what an in-process provider is served for a flag that uses segments.
func (v *view) FlagInProcess(flagKey string) (*flagdef.InternalFlag, string) {
	return v.set.InProcess(flagKey)
}

// FlagSegmentKind returns the kind of the segments that the rules of a flag use.
func (v *view) FlagSegmentKind(flagKey string) flagdef.SegmentKind {
	return v.set.SegmentKind(flagKey)
}

// GetFlagsFromCache returns the flags of the flag set. The flags are the ones the evaluations use: the caller reads
// them and never changes them.
func (v *view) GetFlagsFromCache() (map[string]flagdef.Flag, error) {
	return v.set.Configuration(nil), nil
}

// GetFlagsFromCacheWithContext is GetFlagsFromCache.
func (v *view) GetFlagsFromCacheWithContext(_ context.Context) (map[string]flagdef.Flag, error) {
	return v.set.Configuration(nil), nil
}

// GetCacheRefreshDate is the date the flag set was last modified.
func (v *view) GetCacheRefreshDate() time.Time { return v.set.ModifiedAt }

// ConfigETag is the identity of the configuration of the flag set.
func (v *view) ConfigETag() string { return v.set.ConfigETag() }

// ConfigStamp names the scheduled steps that have taken effect now (see [flagruntime.FlagSet.Stamp]).
func (v *view) ConfigStamp() string { return v.set.Stamp(clock.Now()) }

// ConfigSnapshot is the snapshot of the swap that produced the configuration of the flag set: the view is made when
// the flag set is rebuilt, and kept while it is not.
func (v *view) ConfigSnapshot() uint64 { return v.snapshot }

// ConfigModified is the date of the configuration of the flag set: the newest modification time that the store
// reported among its files, the same on every replica that serves them.
func (v *view) ConfigModified() time.Time { return v.date }

// GetEvaluationContextEnrichment returns a copy of the enrichment of the flag set.
func (v *view) GetEvaluationContextEnrichment() map[string]any {
	return v.adapter.eval.EvaluationContextEnrichment(v.set)
}

// CollectEventData hands the event to the exporters; a full queue drops it, see [view.AcceptEventData].
func (v *view) CollectEventData(event *exporter.FeatureEvent) {
	v.adapter.collectClient(event)
}

// AcceptEventData hands the event to the exporters and reports whether their queue took it.
func (v *view) AcceptEventData(event *exporter.FeatureEvent) bool {
	return v.adapter.collectClient(event)
}

// AcceptTrackingEventData hands the event to the exporters of event type tracking and reports whether their queue took
// it.
func (v *view) AcceptTrackingEventData(event *exporter.TrackingEvent) bool {
	return v.adapter.collectClient(event)
}

// FlagChange returns the hashes of the flags, computed once for the flag set. The map is shared: read it only.
func (v *view) FlagChange() (map[string]uint32, uint32, error) {
	change, err := v.set.Change()
	if err != nil {
		return nil, 0, fmt.Errorf("hashing the flags of %q: %w", v.set.Name, err)
	}

	return change.Flags, change.Hash, nil
}

// FlagChangeTag is the ETag of the flag change body, made once for the flag set.
func (v *view) FlagChangeTag() (string, error) {
	tag, err := v.set.ChangeTag(etag.BodyTag)
	if err != nil {
		return "", fmt.Errorf("tagging the flag change of %q: %w", v.set.Name, err)
	}

	return tag, nil
}

// FlagChangeBody is the body of the flag change answer, encoded once for the flag set.
func (v *view) FlagChangeBody() ([]byte, error) {
	body, err := v.set.ChangeBody()
	if err != nil {
		return nil, fmt.Errorf("encoding the flag change of %q: %w", v.set.Name, err)
	}

	return body, nil
}

// ConfigTag is the ETag of the configuration of the listed flags: the hash of what the answer is made of, in double
// quotes.
func (v *view) ConfigTag(flagsToList []string) (string, bool) {
	sum, ok := v.adapter.eval.ConfigTag(v.set, flagsToList)
	if !ok {
		return "", false
	}

	var buf [2 + len(configTagPrefix) + hexBase]byte

	tag := append(buf[:0], '"')
	tag = append(tag, configTagPrefix...)
	tag = strconv.AppendUint(tag, sum, hexBase)
	tag = append(tag, '"')

	return string(tag), true
}

// ConfigBody is the body of the configuration answer of the listed flags, assembled from the encodings of the flag set.
func (v *view) ConfigBody(flagsToList []string) ([]byte, int, bool) {
	return v.adapter.eval.ConfigBody(v.set, flagsToList)
}

// EncodedValue returns the encoding of a variation value that the flag set made when its flags were loaded, or nil.
func (v *view) EncodedValue(flagKey, variation string) flagstate.EncodedValue {
	return v.set.EncodedValue(flagKey, variation)
}

// CollectTrackingEventData hands the event to the exporters of event type tracking; the others never get it.
func (v *view) CollectTrackingEventData(event *exporter.TrackingEvent) {
	v.adapter.collectClient(event)
}

// ForceRefresh is false: a core follows its flag sources by polling and does not refresh on request.
func (*view) ForceRefresh() bool { return false }

// rejection is the closed code of a generation the engine rejected, empty when it did not.
func rejection(decided *flagruntime.Reload) string {
	if decided.Outcome == flagruntime.OutcomeRejected {
		return decided.Code
	}

	return ""
}

// IsPublic reports that the view is the public flag set.
func (v *view) IsPublic() bool { return v.set.Name == flagruntime.PublicName }

// HasFlag reports whether the flag is one of the view.
func (v *view) HasFlag(key string) bool {
	_, ok := v.set.Flag(key)

	return ok
}

// DropNotPublic counts events refused for a flag that is not public.
func (v *view) DropNotPublic(count int) { v.adapter.drop(count) }

// named returns the view of the flag set of that name, nil when there is none. A nil index finds nothing.
func (i *viewsByName) named(name string) *view {
	if i == nil {
		return nil
	}

	if i.byName == nil {
		i.byName = make(map[string]*view, len(i.table.viewsOf()))

		for _, old := range i.table.viewsOf() {
			i.byName[old.set.Name] = old
		}
	}

	return i.byName[name]
}

// attach resolves the series of the flags of the view, once. A view made for a flag set of the same name as one of the
// table it replaces, with the same flag names, takes over the series of that view: nothing is retained or released for
// a reload that did not add or remove a flag.
func (v *view) attach(metrics *metric.Metrics, before *viewsByName) {
	if metrics == nil || v.series.Load() != nil {
		return
	}

	if old := before.named(v.set.Name); old != nil {
		if held := old.series.Load(); held.Holds(len(v.set.Flags), maps.Keys(v.set.Flags)) {
			v.series.Store(held)

			return
		}
	}

	if held := metrics.RetainFlagSeries(len(v.set.Flags), maps.Keys(v.set.Flags)); held != nil {
		v.series.Store(held)
	}
}

// attachUsage resolves the usage counters of the flags of the view, once. The counters are the ledger's, shared by
// every generation of the flag set that holds the flag, so a count survives a reload. A view made for a flag set of the
// same name as one of the table it replaces, with the same flag names, takes over the set of that view: nothing is
// retained or released for a reload that did not add or remove a flag.
func (v *view) attachUsage(ledger *usage.Ledger, before *viewsByName) {
	if ledger == nil || v.usage.Load() != nil {
		return
	}

	if old := before.named(v.set.Name); old != nil {
		if held := old.usage.Load(); held.HoldsAll(len(v.set.Flags), maps.Keys(v.set.Flags)) {
			v.usage.Store(held)

			return
		}
	}

	v.usage.Store(ledger.Retain(v.set.Name, len(v.set.Flags), maps.Keys(v.set.Flags)))
}

func (e adminKeyError) Error() string { return e.err.Error() }

func (e adminKeyError) Unwrap() error { return e.err }
