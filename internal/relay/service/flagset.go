package service

import (
	"context"
	"errors"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// FlagSet is what the HTTP handlers use of one flag set: the evaluation, the flag configuration, the collection of
// events and the refresh. The config v2 core satisfies it (corehttp.Adapter). The evaluations take the context of the
// request: the lookups of the dynamic segments end with it.
// A value that an evaluation returns is shared: the handlers only read it, and never change it.
type FlagSet interface {
	// RawVariation evaluates one flag without a type.
	RawVariation(
		ctx context.Context,
		flagKey string,
		evalCtx ffcontext.Context,
		defaultValue any,
	) (model.RawVarResult, error)
	// GetFlagStates evaluates the listed flags.
	GetFlagStates(ctx context.Context, evalCtx ffcontext.Context, flagsToEvaluate []string) flagstate.AllFlags
	// AllFlagsState evaluates every flag.
	AllFlagsState(ctx context.Context, evalCtx ffcontext.Context) flagstate.AllFlags
	// GetFlagsFromCache returns the flags of the flag set.
	GetFlagsFromCache() (map[string]flagdef.Flag, error)
	// GetFlagsFromCacheWithContext is GetFlagsFromCache with the context of the request.
	GetFlagsFromCacheWithContext(ctx context.Context) (map[string]flagdef.Flag, error)
	// GetCacheRefreshDate is the date the flags were last refreshed.
	GetCacheRefreshDate() time.Time
	// GetEvaluationContextEnrichment is the enrichment that every evaluation of the flag set gets.
	GetEvaluationContextEnrichment() map[string]any
	// FlagSetCollector hands the events to the exporters.
	FlagSetCollector
	// ForceRefresh asks the flag source for the latest flags and reports whether it did.
	ForceRefresh() bool
	// FlagSetCapable states the optional behaviour of the flag set.
	FlagSetCapable
}

// FlagSetCollector is the part of [FlagSet] that hands the events to the exporters.
type FlagSetCollector interface {
	// CollectEventData hands a feature event to the exporters.
	CollectEventData(event *exporter.FeatureEvent)
	// CollectTrackingEventData hands a tracking event to the exporters.
	CollectTrackingEventData(event *exporter.TrackingEvent)
}

// PublicScope is a [FlagSet] that knows its flags: the events of a caller are accepted for the flags of its flag set
// and no other (a caller without an API key is a caller of the public flags only).
type PublicScope interface {
	// IsPublic reports that the flag set is the public one.
	IsPublic() bool
	// HasFlag reports whether the flag is one of the flag set.
	HasFlag(key string) bool
	// DropNotPublic counts events that were refused because their flag is not public.
	DropNotPublic(count int)
}

// ErrFlagSetNotFound is what an error of [FlagSetResolver.FlagSet] wraps (errors.Is) when no flag set is linked to the
// key: it is unknown, or a reload removed it.
var ErrFlagSetNotFound = errors.New("flagset not found for API key")

// ErrAdminKey is what an error of [FlagSetResolver.FlagSet] wraps (errors.Is) when the key is an admin key: it
// authenticates, and it is linked to no flag set.
var ErrAdminKey = errors.New("the key is an admin key")

type adminKeyError struct{ msg string }

func (e *adminKeyError) Error() string { return e.msg }

func (*adminKeyError) Unwrap() error { return ErrAdminKey }

// NewAdminKeyError returns the error of a resolver for an admin key, with the message of the answer: it wraps
// [ErrAdminKey].
func NewAdminKeyError(msg string) error { return &adminKeyError{msg: msg} }

// FlagSetResolver finds the flag set of an API key. It is the seam of the HTTP layer: the config v2 core implements
// it, the tests of the handlers implement it on engine clients.
type FlagSetResolver interface {
	// FlagSet returns the flag set linked to the API Key
	FlagSet(apiKey string) (FlagSet, error)
	// FlagSetName returns the name of the flagset linked to the API Key.
	// In default mode it returns the default flagset name, with flagsets it returns an
	// error if the API Key is empty or not linked to a flagset.
	FlagSetName(apiKey string) (string, error)
	// IsDefaultFlagSet returns true if the manager is in default mode (no flagsets configured)
	IsDefaultFlagSet() bool
	// ResolverCapable states the optional behaviour of the resolver.
	ResolverCapable
}

// SegmentUser is a [FlagSet] that knows which segments the rules of its flags use: the flag configuration endpoint
// lists them next to the flag. A flag set that does not implement it lists none.
type SegmentUser interface {
	// FlagSegments returns the sorted names of the segments that the rules of the flag use, nil for a flag that uses
	// none, and whether one of them is dynamic (its members live in a store, so the flag needs the server to be
	// evaluated).
	FlagSegments(flagKey string) (names []string, requiresServerEvaluation bool)
	// FlagSegmentKind is the kind of the segments that the rules of the flag use (the one that needs the most from the
	// server when it uses several: lookup, then snapshot), which decides the reason that an in-process provider reads.
	FlagSegmentKind(flagKey string) flagdef.SegmentKind
	// FlagInProcess is what an in-process provider is served for a flag that uses segments: the flag with the members
	// of its segments written in its rules (and an empty reason), or the reason that it is refused (and nil).
	FlagInProcess(flagKey string) (inlined *flagdef.InternalFlag, refusal string)
}

// ConfigVersioned is a [FlagSet] that knows which configuration it serves: the OFREP bulk evaluation compares it with
// the configuration a client was notified of.
type ConfigVersioned interface {
	// ConfigETag is the identity of the configuration of the flag set, the one the change notification carries.
	ConfigETag() string
	// ConfigModified is the date of the configuration of the flag set (the newest modification time that the store
	// reported among its files, the same on every replica), zero when it has none.
	ConfigModified() time.Time
	// ConfigSnapshot is the number of the swap of the relay that produced the configuration of the flag set; it only
	// grows. The change streams never announce a change that is older than the state their client connected at.
	// Zero when unknown (embed [UnorderedConfig]).
	ConfigSnapshot() uint64
	// ConfigStamp names the scheduled steps that have taken effect in the configuration: empty when none has (and for a
	// flag set with no schedule), else a text that changes each time a step or an experimentation window boundary is
	// passed. It is the same on every replica at the same time. The change streams add it to the id of their events, so
	// that the event of a step is another event than the one of the configuration it belongs to.
	ConfigStamp() string
}

// UnorderedConfig is the default of [ConfigVersioned.ConfigSnapshot] for a flag set that does not know the order of its
// configurations: the streams then announce every change.
type UnorderedConfig struct{}

// ConfigSnapshot is zero: unknown.
func (UnorderedConfig) ConfigSnapshot() uint64 { return 0 }

// ConfigStamp is empty: no step is known.
func (UnorderedConfig) ConfigStamp() string { return "" }

// EventAcceptor is a [FlagSet] that tells whether it accepted an event (feature or tracking): its queue to the
// exporters is bounded
// and a full queue drops the event. The collector then counts only the accepted events as ingested. A flag set that
// does not implement it accepts every event.
type EventAcceptor interface {
	// AcceptEventData hands a feature event to the exporters and reports whether it was accepted.
	AcceptEventData(event *exporter.FeatureEvent) bool
	// AcceptTrackingEventData hands a tracking event to the exporters and reports whether it was accepted.
	AcceptTrackingEventData(event *exporter.TrackingEvent) bool
}

// FlagChanger is a [FlagSet] that keeps the hashes of its flags: the flag change endpoint answers with them and never
// encodes a flag itself, so a flag set that does not implement it cannot answer the endpoint. The hashes are computed
// once for the flag set, by the first call. The returned map is shared: the caller only reads it.
type FlagChanger interface {
	// FlagChange returns the hash of every flag and the hash of the whole table.
	FlagChange() (flags map[string]uint32, hash uint32, err error)
}

// FlagChangeTagger is a [FlagSet] that knows the ETag of the body of the flag change answer without building it: the
// tag is made once for the flag set, from the encoding that the endpoint writes.
type FlagChangeTagger interface {
	// FlagChangeTag returns the ETag of the flag change body, the same as the one of a hash of the bytes that the
	// endpoint sends, and the error of [FlagChanger.FlagChange].
	FlagChangeTag() (string, error)
}

// FlagChangeBodier is a [FlagSet] that keeps the body of the flag change answer: it is encoded once for the flag set
// (the bytes its tag is made from) and every request sends the same bytes.
type FlagChangeBodier interface {
	// FlagChangeBody returns the body of the flag change answer with its final newline, and the error of
	// [FlagChanger.FlagChange]. The bytes are shared: the caller only writes them.
	FlagChangeBody() ([]byte, error)
}

// ConfigTagger is a [FlagSet] that knows the ETag of the answer of the flag configuration endpoint without building it.
type ConfigTagger interface {
	// ConfigTag returns the ETag of the configuration of flagsToList (every flag when empty), and whether the flag set
	// can tell it. Two flag sets that give the same tag give the same flags, segments and enrichment in the answer.
	ConfigTag(flagsToList []string) (string, bool)
}

// ConfigBodier is a [FlagSet] that keeps the encoding of each of its flags for the configuration answer: the body is
// assembled from those pieces, no flag is encoded for the request.
type ConfigBodier interface {
	// ConfigBody returns the body of the configuration answer for flagsToList (every flag when empty), with its final
	// newline, the number of flags in it, and whether the flag set could build it. The slice of the answer that lists
	// every flag is shared and READ-ONLY: the caller writes it and never changes it.
	ConfigBody(flagsToList []string) (body []byte, flags int, built bool)
}

// EvaluationIdentity is what makes the answer of a bulk evaluation: the flag set and the evaluation environment its
// flags are evaluated in. Two flag sets with the same identity answer the same request with the same states, as long as
// the flags of the request are pre-taggable (see [EvaluationTagger]).
type EvaluationIdentity struct {
	// Name is the name of the flag set.
	Name string
	// State is the state of the flag set.
	State string
	// Content is the hash of the flags of the flag set and of the segments they use.
	Content uint64
	// Enrichment is the hash of the enrichment merged into every evaluation of the flag set.
	Enrichment uint64
	// Flags is the number of flags of the flag set.
	Flags int
}

// EvaluationTagger is a [FlagSet] that tells, before a bulk evaluation runs, whether its answer is decided by the flag
// set and the request alone: the OFREP bulk evaluation then keeps the tag of the answers it sent, by the hash of their
// inputs, and answers a request that carries the tag with a 304, without evaluating a flag.
type EvaluationTagger interface {
	// EvaluationIdentity returns the identity of the bulk evaluation of flagsToEvaluate (every flag when empty), and
	// whether it can be tagged: every flag that it evaluates has an answer that is a function of the identity and of the
	// request context alone (no scheduled rollout, experimentation, progressive rollout or dynamic segment).
	EvaluationIdentity(flagsToEvaluate []string) (EvaluationIdentity, bool)
}

// ValueEncoder is a [FlagSet] that keeps the JSON encoding of the variation values of its flags, made when the flags
// were loaded. A response writes the stored bytes where it would encode the value: see [helper.EncodedOr].
type ValueEncoder interface {
	// EncodedValue returns the encoding of the value of a variation of a flag, or the zero value when the flag set
	// keeps none (a scalar, a large value, a flag with scheduled steps, an unknown flag or variation). The result is
	// shared and read only.
	EncodedValue(flagKey, variation string) flagstate.EncodedValue
}

// StateVisitor receives the states of a bulk evaluation.
type StateVisitor interface {
	// Expect is called once, before the first Visit, with the most states that will be visited.
	Expect(count int)
	// Visit receives the state of one flag. The state is valid during the call only (the next flag reuses it): the
	// visitor copies what it keeps. The metadata map of the state is READ-ONLY: it can be the map that the flag shares
	// with all its answers, so a visitor reads it, encodes it or keeps it, and copies it (flagstate.CopyMetadata)
	// before it adds or deletes a key.
	Visit(key string, state *flagstate.FlagState)
}

// OrderedEvaluator is a [FlagSet] that evaluates a bulk request in ascending key order, without building the table of
// the states.
type OrderedEvaluator interface {
	// EachFlagState evaluates flagsToEvaluate (every flag when empty), each flag once, and hands each state to visit in
	// ascending key order. A name that the flag set does not hold is left out. The states are READ-ONLY, as the ones of
	// GetFlagStates are.
	EachFlagState(ctx context.Context, evalCtx ffcontext.Context, flagsToEvaluate []string, visit StateVisitor)
}

// FlagCounter is a [FlagSet] that counts the evaluations of its flags on series that it resolved when it was built, so
// that a count makes no label map and no name list for the request. Both methods report false when the flag set does
// not hold the flag: the caller counts it by name, as it does for a flag set that has no counters.
type FlagCounter interface {
	// CountEvaluation counts one evaluation of the flag (the single evaluation metric).
	CountEvaluation(flagKey string) bool
	// CountBulk counts the flag in a bulk evaluation (the metric by flag name, only when it is collected).
	CountBulk(flagKey string) bool
}

// SpanAttributer is a [FlagSet] that knows which request headers and flag metadata keys the evaluation spans carry: the
// entries of the bootstrap configuration with the ones of the flag, resolved when the flag set was built.
type SpanAttributer interface {
	// SpanAttributes is the set of the spans of the evaluation of the flag: the entries of the bootstrap and the ones
	// the flag adds. Nil when none is configured. The set is READ-ONLY.
	SpanAttributes(flagKey string) *spanattr.Set
	// BaseSpanAttributes is the set of the bootstrap alone: the one of the spans that answer many flags at once.
	BaseSpanAttributes() *spanattr.Set
}

// UsageCounter is a [FlagSet] that counts the answers that hold its flags, for the usage records of the exporters
// (see [exporter.UsageEvent]). The counters are resolved when the flag set is built: a count is a few atomic
// operations, with no lock and no allocation, and the cost of a whole-set answer does not depend on the number of
// flags.
type UsageCounter interface {
	// CountUsage counts one answer that held the flag; a flag that the flag set does not hold is not usage and
	// is not counted.
	CountUsage(flagKey string)
	// CountUsageList counts one answer that held the listed flags, each once; the names that are not flags of the flag
	// set are left out. An empty list is every flag of the flag set.
	CountUsageList(flagKeys []string)
}

// RefreshOutcome is what a refresh on request found.
type RefreshOutcome struct {
	Result            string
	Reason            string
	Rejection         string
	Generation        uint64
	AppliedGeneration uint64
	Changed           bool
	Applied           bool
}

// The results of the poll that a refresh reports.
const (
	// PollUpdated: the poll found changes.
	PollUpdated = "updated"
	// PollNotModified: the poll found nothing new.
	PollNotModified = "not_modified"
	// PollError: the poll failed; the previous generation stays.
	PollError = "error"
)

// Refresher is a [FlagSetResolver] that polls its flag sources on request, through the poll of the schedule: calls
// that arrive together share one poll, and ctx bounds the wait for it.
type Refresher interface {
	// Refresh polls now and returns what the poll found.
	Refresh(ctx context.Context) (RefreshOutcome, error)
	// RefreshFlagSet polls the sources of one flag set now ("" is the one that serves without a key), and no other. A
	// place is polled at most once per server.configSync.minInterval, however many flag sets share it: a call that finds
	// the interval of a place running waits for its end.
	RefreshFlagSet(ctx context.Context, flagSet string) (RefreshOutcome, error)
}

// RefreshScoped is a [FlagSet] that names the flag sources a refresh for it looks at: its own, see
// [Refresher.RefreshFlagSet].
type RefreshScoped interface {
	// RefreshName is the name that [Refresher.RefreshFlagSet] takes for the flag set.
	RefreshName() string
}

// ErrNotPolling is the error of [Refresher.Refresh] when the relay does not poll (not started, or stopped).
var ErrNotPolling = errors.New("the relay is not polling its flag sources")

// RefreshUnsupported is a [FlagSetResolver] whose flag sets can not be refreshed on request: the refresh endpoint
// answers 501 with the reason.
type RefreshUnsupported interface {
	// RefreshUnsupported is the reason, sent to the client.
	RefreshUnsupported() string
}
