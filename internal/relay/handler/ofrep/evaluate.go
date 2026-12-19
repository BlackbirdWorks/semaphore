package ofrep

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// EvaluateCtrl serves the OFREP evaluation requests of the relay proxy.
type EvaluateCtrl struct {
	// configGate starts the flag source checks that a bulk evaluation naming a newer configuration asks for.
	configGate     *configsync.Gate
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
	tracing        tracing.Providers
	// memo remembers the tags of the bulk answers whose inputs decide their body; nil when it is off.
	memo *tagMemo
	// jsonType is the value of the Content-Type header of an answer, made once by [NewOFREPEvaluate]: the header map of
	// a response takes the slice as it is (nothing writes into it), where Set would allocate one for each answer. It has
	// the capacity of its length, so Header().Add on a response appends into a new array and never into this one;
	// only a write at index 0 would reach it, and nothing in the chain does that. Every
	// controller comes from the constructor (the fields are not exported, and the zero value has no resolver).
	jsonType []string
	// sseURLKeyPrefix is the SSE URL followed by the start of its query, made once by [NewOFREPEvaluate].
	sseURLKeyPrefix string
	eventStream     EventStream
	// maxBodyBytes is the largest request body, set by [NewOFREPEvaluate].
	maxBodyBytes int64
	// allowContextDateTime keeps the currentDateTime that a client sends in its context (server.allowContextDateTime).
	allowContextDateTime bool
	// anonymousConfigSync lets a caller of the public flag set start a flag source check
	// (server.configSync.allowAnonymous).
	anonymousConfigSync bool
	// exposeErrors puts the text of the errors of reading a request in the answers (the debug level); off, an answer
	// holds no text of the decoder, of a read or of a bucketing key path.
	exposeErrors bool
	// legacyMetadataOnly drops MetadataCacheable, LegacyMetadataCacheable is always sent.
	legacyMetadataOnly bool
}

// Option customizes an EvaluateCtrl.
type Option func(*EvaluateCtrl)

// WithTracing gives the controller the providers its spans are started from (the ones the server was given). Without
// it the controller starts spans that record nothing: it never reads the global provider of OpenTelemetry.
func WithTracing(providers tracing.Providers) Option {
	return func(h *EvaluateCtrl) { h.tracing = providers }
}

// WithConfigGate sets the gate that starts the flag source checks of the bulk evaluations that name a newer
// configuration. Without it a bulk evaluation never waits for a check (the gate runs under the server, see
// [configsync.Gate.Run]).
func WithConfigGate(gate *configsync.Gate) Option {
	return func(h *EvaluateCtrl) { h.configGate = gate }
}

// WithBulkTagMemo sets the number of bulk answers whose tag the controller remembers (see [DefaultBulkTagMemo]): the
// request that holds the tag of a remembered answer is answered 304 with no flag evaluated. A size that is not positive
// turns the memo off: every request evaluates.
func WithBulkTagMemo(size int) Option {
	return func(h *EvaluateCtrl) { h.memo = newTagMemo(size) }
}

// WithMaxBodyBytes sets the largest request body of an evaluation (single and bulk): a body over it is refused and is
// not read past the limit. The answer is the one OFREP defines for a request that can not be read, 400 with the error
// code INVALID_CONTEXT (the pinned OFREP document has no 413). Zero or less is [helper.DefaultEvaluationMaxBodyBytes].
func WithMaxBodyBytes(limit int64) Option {
	return func(h *EvaluateCtrl) { h.maxBodyBytes = limit }
}

// WithAnonymousConfigSync lets a caller without an API key (the public flag set) make the relay check its flag sources
// with the flagConfigEtag and flagConfigLastModified parameters. Off by default: anyone could make the relay poll its
// flag sources, at the rate of the gate, with a value that never comes.
func WithAnonymousConfigSync(allow bool) Option {
	return func(h *EvaluateCtrl) { h.anonymousConfigSync = allow }
}

// WithAllowContextDateTime lets the currentDateTime of the context of a request move the clock of its evaluation. Off
// by default: a caller must not be able to open a scheduled rollout early.
func WithAllowContextDateTime(allow bool) Option {
	return func(h *EvaluateCtrl) { h.allowContextDateTime = allow }
}

// WithExposeErrors sets whether the answers carry the text of the errors of reading the request and of the
// evaluation (the debug level of the server). It is off by default: the text of a network read or of a bucketing key
// path is internal.
func WithExposeErrors(expose bool) Option {
	return func(h *EvaluateCtrl) { h.exposeErrors = expose }
}

// WithLegacyMetadataOnly stops the controller from adding the Semaphore metadata keys
// (semaphore_cacheable) next to the legacy ones.
func WithLegacyMetadataOnly(legacyOnly bool) Option {
	return func(h *EvaluateCtrl) { h.legacyMetadataOnly = legacyOnly }
}

// NewOFREPEvaluate returns the controller that evaluates flags through the OFREP API.
func NewOFREPEvaluate(
	flagsetManager service.FlagSetResolver,
	metrics *metric.Metrics,
	eventStream EventStream,
	opts ...Option,
) EvaluateCtrl {
	ctrl := EvaluateCtrl{
		flagsetManager: flagsetManager,
		metrics:        metrics,
		eventStream:    eventStream,
		memo:           newTagMemo(DefaultBulkTagMemo),
		jsonType:       []string{protocol.MIMEApplicationJSON}[:1:1],
	}
	for _, opt := range opts {
		opt(&ctrl)
	}

	if ctrl.maxBodyBytes <= 0 {
		ctrl.maxBodyBytes = helper.DefaultEvaluationMaxBodyBytes
	}

	ctrl.sseURLKeyPrefix = eventStream.sseURL + "?apiKey="

	return ctrl
}

// Evaluate is the entry point to evaluate a flag using the OpenFeature Remote Evaluation Protocol.
func (h *EvaluateCtrl) Evaluate(w http.ResponseWriter, r *http.Request) error {
	return h.EvaluateResolved(w, r, nil)
}

// EvaluateResolved is Evaluate with the flag set that the authentication resolved (nil for none).
func (h *EvaluateCtrl) EvaluateResolved(w http.ResponseWriter, r *http.Request, resolved service.FlagSet) error {
	flagKey := r.PathValue("flagKey")
	if flagKey == "" {
		return writeJSON(w, http.StatusBadRequest, NewEvaluateError(flagKey, flagdef.ErrorCodeGeneral,
			"No key provided in the URL"))
	}

	reqBody, err := bindOFREPRequest(w, r, h.maxBodyBytes)
	if err != nil {
		return writeJSON(
			w,
			http.StatusBadRequest,
			NewEvaluateError(flagKey, flagdef.ErrorCodeInvalidContext, h.requestErrorDetails(err)),
		)
	}

	helper.StripContextDateTime(h.allowContextDateTime, reqBody.Context)

	validateErr := assertOFREPEvaluateRequest(&reqBody)
	if validateErr != nil {
		return writeJSON(w, http.StatusBadRequest, model.OFREPEvaluateResponseError{
			OFREPCommonResponseError: *validateErr,
			Key:                      flagKey,
		})
	}

	evalCtx, err := evaluationContextFromOFREPRequest(&reqBody)
	if err != nil {
		return writeJSON(w, http.StatusBadRequest, err)
	}

	ctx, span := h.tracing.Tracer().Start(r.Context(), "flagEvaluation")
	defer span.End()

	flagset, httpErr := helper.RequestFlagSetOf(r, resolved, h.flagsetManager)
	if httpErr != nil {
		return fmt.Errorf("getting the flag set of the evaluation: %w", flagSetError(httpErr))
	}

	// we set a nil value to the default value to avoid the default value to be used.
	var defaultValue any

	flagValue, _ := flagset.RawVariation(ctx, flagKey, evalCtx, defaultValue)
	h.countEvaluation(ctx, flagset, flagKey, flagValue.ErrorCode)
	countUsage(ctx, flagset, flagKey)

	if flagValue.Reason == flagdef.ReasonError {
		// the failing evaluations are the ones that an operator filters the traces for: they get the request headers
		// of the bootstrap (the flag, if there is one, has no metadata on an error)
		helper.SpanRequestHeaders(span, flagset, r)

		details := "Error while evaluating the flag: " + flagKey

		if flagValue.ErrorCode == flagdef.ErrorCodeFlagNotFound {
			return writeJSON(w, http.StatusNotFound, NewNotFoundError(flagKey, details))
		}

		return writeJSON(w, http.StatusBadRequest, NewEvaluateError(flagKey, flagValue.ErrorCode, details))
	}

	// a span that is not recording drops its attributes. The value is never one: it is flag content
	if span.IsRecording() {
		span.SetAttributes(
			attribute.String("flagEvaluation.flagName", flagKey),
			attribute.Bool("flagEvaluation.trackEvents", flagValue.TrackEvents),
			attribute.String("flagEvaluation.variant", flagValue.VariationType),
			attribute.Bool("flagEvaluation.failed", flagValue.Failed),
			attribute.String("flagEvaluation.version", flagValue.Version),
			attribute.String("flagEvaluation.reason", flagValue.Reason),
			attribute.String("flagEvaluation.errorCode", flagValue.ErrorCode),
			attribute.Bool("flagEvaluation.cacheable", flagValue.Cacheable),
		)
	}

	helper.SpanFlagAttributes(span, flagset, flagKey, r, flagValue.Metadata)

	// the encoding of the value that the flag set made when it was loaded, in place of the value
	enc := flagset.Capabilities().Values

	value := helper.EncodedOr(enc, flagKey, flagValue.VariationType, flagValue.Reason,
		ofrepValue(flagValue.Reason, flagValue.Value))
	reason := ofrepReason(flagValue.Reason)

	// pointers: the encoder calls the streaming method of the result only on a value that it can address
	return h.writeSingle(w, flagKey, &flagValue, value, reason)
}

// BulkEvaluate is the entry point to evaluate in bulk flags using the OpenFeature Remote Evaluation Protocol.
func (h *EvaluateCtrl) BulkEvaluate(w http.ResponseWriter, r *http.Request) error {
	return h.BulkEvaluateResolved(w, r, nil)
}

// BulkEvaluateResolved is BulkEvaluate with the flag set that the authentication resolved (nil for none).
func (h *EvaluateCtrl) BulkEvaluateResolved(w http.ResponseWriter, r *http.Request, resolved service.FlagSet) error {
	var request model.OFREPEvalFlagRequest

	request, err := bindOFREPRequest(w, r, h.maxBodyBytes)
	if err != nil {
		return writeJSON(w, http.StatusBadRequest, NewOFREPCommonError("INVALID_CONTEXT", h.requestErrorDetails(err)))
	}

	helper.StripContextDateTime(h.allowContextDateTime, request.Context)

	validateErr := assertOFREPEvaluateRequest(&request)
	if validateErr != nil {
		return writeJSON(w, http.StatusBadRequest, validateErr)
	}

	evalCtx, err := evaluationContextFromOFREPRequest(&request)
	if err != nil {
		return writeJSON(w, http.StatusBadRequest, err)
	}

	ctx, span := h.tracing.Tracer().Start(r.Context(), "AllFlagsState")
	defer span.End()

	flagset, httpErr := helper.RequestFlagSetOf(r, resolved, h.flagsetManager)
	if httpErr != nil {
		return fmt.Errorf("getting the flag set of the bulk evaluation: %w", flagSetError(httpErr))
	}

	if target, named := configsync.FromRequest(r); named && h.behind(flagset, target) {
		// whatever the check finds, and even when the wait ends first, the request is answered from the runtime the
		// relay serves now: a key that the new generation removed gets the answer a new request would get
		h.checkFlagSources(ctx)

		// the authentication of the request resolved the flag set it holds: look it up again
		fresh, freshErr := helper.FlagSet(h.flagsetManager, helper.APIKey(r))
		if freshErr != nil {
			return fmt.Errorf("getting the flag set of the bulk evaluation: %w", flagSetError(freshErr))
		}

		flagset = fresh
	}

	// the span of a request that answers many flags has the request headers of the bootstrap, whatever the answer
	helper.SpanRequestHeaders(span, flagset, r)

	flagList := evalCtx.ExtractProtectedFields().FlagList

	// when every flag of the request has an answer that nothing but the request and the flag set decides, a client that
	// holds the tag of the answer is answered without an evaluation (see bulkKey)
	key, memoizable := h.bulkKey(r, flagset, request.Context, flagList)
	held := r.Header[ifNoneMatchHeader]

	if memoizable && h.answerNotModified(w, held, key) {
		h.noteNotModified(ctx, flagset, flagList)

		return nil
	}

	// if no flag is not provided, we evaluate all available flags; the answer of a request that holds the tag is never
	// built
	run := new(bulkRun)
	response := &run.response

	collect := h.bulkFlags(ctx, flagset, evalCtx, flagList, run)

	if h.eventStream.IsEnabled() {
		response.EventStreams = h.buildEventStreams(r)
	}

	// the flags of an ordered flag set are evaluated while the answer is encoded: each goes to the encoder as it is
	// evaluated
	body, err := jsonkit.MarshalWireLine(response)

	// the flags were evaluated whether or not the answer could be encoded: the request is counted either way
	h.noteBulk(ctx, span, flagset, flagList, collect, response.Flags)

	if err != nil {
		return fmt.Errorf("writing the OFREP response: encoding the JSON response: %w", err)
	}

	return h.writeTagged(w, held, key, memoizable && ctx.Err() == nil, body)
}

// noteNotModified counts the 304 as the 200 it replaces: the client holds the answer and uses its flags.
func (h *EvaluateCtrl) noteNotModified(ctx context.Context, flagset service.FlagSet, flagList []string) {
	if ctx.Err() != nil {
		return
	}

	h.metrics.IncAllFlagCall()
	h.metrics.IncBulkNotModified()
	countUsageList(flagset, flagList)
}

// cacheableKeys is the number of keys that the cacheable answer adds to its metadata.
const cacheableKeys = 2

// writeSingle writes the answer of a single evaluation. A typed answer and its metadata are on the stack, so the
// response struct is not heap-allocated; the standard encoder writes it into one newline-terminated buffer.
func (h *EvaluateCtrl) writeSingle(
	w http.ResponseWriter, flagKey string, flagValue *coremodel.RawVarResult, value any, reason string,
) error {
	// the body is complete before the status is sent: a value that cannot be encoded is an error answer, not a 200
	// with an error body
	var (
		body []byte
		err  error
	)

	metadata, relay, typed := h.singleMetadata(flagValue)
	if typed {
		h.metrics.IncTypedMetadataAnswer()

		line := model.OFREPEvaluateRelayResponse{
			Key: flagKey, Value: value, Reason: reason, Variant: flagValue.VariationType, Metadata: nil,
		}
		if !relay.Empty() {
			line.Metadata = &relay
		}

		body, err = jsonkit.MarshalWireLine(&line)
	} else {
		resp := model.OFREPEvaluateSuccessResponse{
			Key: flagKey, Value: value, Reason: reason, Variant: flagValue.VariationType, Metadata: metadata,
		}

		body, err = jsonkit.MarshalWireLine(&resp)
	}

	if err != nil {
		return fmt.Errorf("writing the OFREP response: %w", err)
	}

	w.Header()[protocol.HeaderContentType] = h.jsonType
	w.WriteHeader(http.StatusOK)

	_, err = w.Write(body)
	if err != nil {
		return fmt.Errorf("writing the OFREP response: %w", helper.ResponseSent(err))
	}

	return nil
}

// withSegmentStatus adds the segment status to the metadata: a map that is already a copy that belongs to the answer
// takes the key as it is, so an answer is copied once, whatever keys it adds.
func withSegmentStatus(metadata map[string]any, owned bool, status segment.Status) map[string]any {
	if owned {
		return flagstate.SetSegmentStatus(metadata, status)
	}

	return flagstate.WithSegmentStatus(metadata, status)
}

// singleMetadata is the metadata of the answer to a single evaluation: a [model.RelayMetadata] when the flag has no
// metadata of its own and the answer has a key of the relay to add (the keys are fields, no map is built; the last
// result reports it), else a map.
// The map of a result can be shared by every answer of its flag, so the keys that this answer adds go into a copy of
// it, made only when there is a key to add.
func (h *EvaluateCtrl) singleMetadata(
	flagValue *coremodel.RawVarResult,
) (map[string]any, model.RelayMetadata, bool) {
	status := model.SegmentStatusNone
	if !h.legacyMetadataOnly {
		status = reportedStatus(flagValue.SegmentStatus)
	}

	// the typed keys pay only when this answer has a key to add: an answer with none shares the map of its outcome,
	// which is built at reload, and needs no value of its own
	name, relayOnly := relayKeysOnly(flagValue.Metadata)
	defaultRule := h.answeredByDefaultRule(flagValue.Reason)

	if relayOnly && (flagValue.Cacheable || status != model.SegmentStatusNone || defaultRule) {
		return nil, model.RelayMetadata{
			EvaluatedRuleName: name,
			LegacyCacheable:   flagValue.Cacheable,
			Cacheable:         flagValue.Cacheable && !h.legacyMetadataOnly,
			DefaultRule:       defaultRule,
			SegmentStatus:     status,
		}, true
	}

	// the map of a result that its flag does not share belongs to the answer: the keys go into it, as before the maps
	// were shared; a shared map is copied first
	metadata := flagValue.Metadata
	owned := flagValue.MetadataOwned

	if defaultRule {
		// before the keys below: they write into the copy
		metadata = flagstate.WithDefaultRule(metadata)
		owned = true
	}

	if flagValue.Cacheable {
		if !owned {
			metadata = flagstate.CopyMetadata(metadata, cacheableKeys)
			owned = true
		}

		if !h.legacyMetadataOnly {
			metadata[MetadataCacheable] = true
		}

		metadata[LegacyMetadataCacheable] = true
	}

	if !h.legacyMetadataOnly && flagValue.SegmentStatus.Reported() {
		metadata = withSegmentStatus(metadata, owned, flagValue.SegmentStatus)
		owned = true
	}

	return documentMetadata(metadata, owned), model.RelayMetadata{}, false
}

// answeredByDefaultRule reports whether an answer of the engine carries [MetadataDefaultRule]: the default rule of a
// flag that has targeting rules answered (the engine's DEFAULT, sent as TARGETING_MATCH), unless the Semaphore metadata
// is disabled.
func (h *EvaluateCtrl) answeredByDefaultRule(reason flagdef.ResolutionReason) bool {
	return reason == flagdef.ReasonDefault && !h.legacyMetadataOnly
}

// reportedStatus is the status of the segment lookups for the metadata of an answer: none when they were healthy or
// there was none.
func reportedStatus(status segment.Status) model.SegmentStatus {
	switch status {
	case segment.StatusStale:
		return model.SegmentStatusStale
	case segment.StatusNotConfigured:
		return model.SegmentStatusNotConfigured
	case segment.StatusStoreError:
		return model.SegmentStatusStoreError
	case segment.StatusNone, segment.StatusHealthy:
	}

	return model.SegmentStatusNone
}

// relayKeysOnly reports whether the metadata of a result holds no key but, at most, the name of the rule that gave the
// answer, and returns the name. A map that holds only that key with a name that is a string gives the same bytes as the
// typed keys, so a flag that wrote such a key itself is told apart by nothing but the bytes, which are the same.
func relayKeysOnly(metadata map[string]any) (string, bool) {
	switch len(metadata) {
	case 0:
		return "", true
	case 1:
		name, ok := metadata[flagdef.EvaluatedRuleNameKey].(string)

		return name, ok && name != ""
	default:
		return "", false
	}
}

// noteBulk counts the bulk evaluation and adds its size to the span.
func (h *EvaluateCtrl) noteBulk(
	ctx context.Context, span trace.Span, flagset service.FlagSet, flagList []string,
	collect *bulkCollector, flags []model.OFREPFlagBulkEvaluateSuccessResponse,
) {
	count := len(flags)
	keys := []string(nil)

	if collect != nil {
		count, keys = collect.count, collect.keys
	} else if h.metrics.ShouldCollectBulkMetrics() {
		keys = make([]string, 0, len(flags))
		for i := range flags {
			keys = append(keys, flags[i].Key)
		}
	}

	if ctx.Err() == nil {
		h.countBulk(flagset, keys)
		countUsageList(flagset, flagList)
	}

	if span.IsRecording() {
		span.SetAttributes(
			attribute.Int("AllFlagsState.numberEvaluation", count),
		)
	}
}

// bulkFlags evaluates the flags of a bulk request and returns their entries in ascending key order: a flag set that
// evaluates in order hands them over in order, any other is sorted.
func (h *EvaluateCtrl) bulkFlags(
	ctx context.Context, flagset service.FlagSet, evalCtx ffcontext.EvaluationContext, flagList []string,
	run *bulkRun,
) *bulkCollector {
	caps := flagset.Capabilities()

	if caps.Ordered == nil {
		run.response.Flags = h.bulkFlagsSorted(ctx, flagset, evalCtx, flagList)

		return nil
	}

	// the flags come in key order: no table of the states, no sort, and no table of the items
	collect := &run.collector
	collect.ctrl, collect.values, collect.keepKeys = h, caps.Values, h.metrics.ShouldCollectBulkMetrics()
	run.response.Source = func(enc *jsontext.Encoder) error {
		collect.enc = enc
		caps.Ordered.EachFlagState(ctx, evalCtx, flagList, collect)

		return collect.err
	}

	return collect
}

// bulkItem is the entry of a flag in the answer of a bulk evaluation.
func (h *EvaluateCtrl) bulkItem(
	enc service.ValueEncoder, key string, val *flagstate.FlagState,
) model.OFREPFlagBulkEvaluateSuccessResponse {
	variant := val.VariationType
	if val.Reason == flagdef.ReasonDisabled {
		// the single evaluation of a disabled flag answers SdkDefault: the item says the same
		variant = flagdef.VariationSDKDefault
	}

	metadata, relay := h.bulkMetadata(val)

	return model.OFREPFlagBulkEvaluateSuccessResponse{
		Key:          key,
		Value:        helper.EncodedOr(enc, key, val.VariationType, val.Reason, ofrepValue(val.Reason, val.Value)),
		Reason:       ofrepBulkReason(val.Reason),
		Variant:      variant,
		Metadata:     metadata,
		ErrorCode:    val.ErrorCode,
		ErrorDetails: h.bulkErrorDetails(key, val),
		Relay:        relay,
	}
}

// bulkRun is what a bulk request builds: the answer and, for a flag set that evaluates in order, the collector that
// writes its items. They are one allocation, and they live as long as the answer is encoded.
type bulkRun struct {
	response  model.OFREPBulkEvaluateSuccessResponse
	collector bulkCollector
}

// bulkCollector writes the states of an ordered bulk evaluation to the encoder of the answer as they are evaluated.
type bulkCollector struct {
	ctrl     *EvaluateCtrl
	values   service.ValueEncoder
	enc      *jsontext.Encoder
	err      error
	keys     []string
	keepKeys bool
	count    int
}

// Expect makes room for the keys, once.
func (c *bulkCollector) Expect(count int) {
	if c.keepKeys {
		c.keys = slices.Grow(c.keys, count)
	}
}

// Visit writes the entry of a flag.
func (c *bulkCollector) Visit(key string, state *flagstate.FlagState) {
	c.count++

	if c.keepKeys {
		c.keys = append(c.keys, key)
	}

	if c.err != nil {
		return
	}

	item := c.ctrl.bulkItem(c.values, key, state)
	c.err = item.MarshalJSONTo(c.enc)
}

// bulkFlagsSorted evaluates the flags of a flag set that does not evaluate in order, and sorts the entries by key.
func (h *EvaluateCtrl) bulkFlagsSorted(
	ctx context.Context, flagset service.FlagSet, evalCtx ffcontext.EvaluationContext, flagList []string,
) []model.OFREPFlagBulkEvaluateSuccessResponse {
	var states flagstate.AllFlags
	if len(flagList) > 0 {
		// if we have a list of flags to evaluate in the evaluation context, we evaluate only those flags.
		states = flagset.GetFlagStates(ctx, evalCtx, flagList)
	} else {
		states = flagset.AllFlagsState(ctx, evalCtx)
	}

	flags := make([]model.OFREPFlagBulkEvaluateSuccessResponse, 0, len(states.GetFlags()))
	enc := flagset.Capabilities().Values

	for key, val := range states.GetFlags() {
		flags = append(flags, h.bulkItem(enc, key, val))
	}

	slices.SortFunc(flags, func(a, b model.OFREPFlagBulkEvaluateSuccessResponse) int {
		return cmp.Compare(a.Key, b.Key)
	})

	return flags
}

// countBulk counts the bulk evaluation and, when the metric has a series by flag name, each flag of the answer: on the
// series that the flag set resolved when it was built, by name for a flag set that has none.
func (h *EvaluateCtrl) countBulk(flagset service.FlagSet, keys []string) {
	h.metrics.IncAllFlagCall()

	if !h.metrics.ShouldCollectBulkMetrics() {
		return
	}

	counters := flagset.Capabilities().Counters

	for _, key := range keys {
		if counters == nil || !counters.CountBulk(key) {
			h.metrics.IncBulkFlag(key)
		}
	}
}

// mayCheck reports whether the caller may make the relay check its flag sources: a caller of the public flag set (no
// key) only when server.configSync.allowAnonymous is on.
func (h *EvaluateCtrl) mayCheck(flagset service.FlagSet) bool {
	if h.anonymousConfigSync {
		return true
	}

	public := flagset.Capabilities().Public

	return public == nil || !public.IsPublic()
}

// behind reports whether the flag set serves another configuration than the one the request names (the
// flagConfigEtag and flagConfigLastModified parameters): a client that was told of a newer configuration must not be
// answered from an older one.
func (h *EvaluateCtrl) behind(flagset service.FlagSet, target configsync.Target) bool {
	versioned := flagset.Capabilities().Versioned

	return versioned != nil && h.mayCheck(flagset) && target.Behind(versioned)
}

// checkFlagSources makes the relay check its flag sources, bounded (see [configsync.Wait]) and rate limited (see
// [configsync.MinInterval]), and reports whether it waited for a check. Whatever the check finds, the request is
// answered with the flag set the relay serves afterwards: never an error.
func (h *EvaluateCtrl) checkFlagSources(ctx context.Context) bool {
	refresher := h.flagsetManager.Capabilities().Refresher

	return refresher != nil && h.configGate != nil && h.configGate.CheckNow(ctx, refresher)
}

// ofrepSSEPath is the path of the relay proxy endpoint streaming flag changes over SSE.
const (
	// MetadataCacheable is the response metadata key telling a provider that it can cache the value.
	MetadataCacheable = "semaphore_cacheable"
	// MetadataDefaultRule is the response metadata key that is true when the default rule answered after the targeting
	// rules of the flag were evaluated and none matched. The reason of such an answer is TARGETING_MATCH, as the
	// answer is the result of a dynamic evaluation; the key tells it from the match of a rule. It is absent otherwise.
	MetadataDefaultRule = flagstate.MetadataDefaultRule
	// LegacyMetadataCacheable is the key GO Feature Flag used for the same information. The upstream
	// providers read it, so it is still sent next to MetadataCacheable.
	LegacyMetadataCacheable = "gofeatureflag_cacheable"
)

const ofrepSSEPath = "/stream/v1/sse/flag/change"

// buildEventStreams returns the eventStreams advertised in the OFREP bulk evaluation
// response (OpenFeature ADR-0008).
// The URL is built from the configured base URL
// and contains the API key of the caller, so the provider can connect without extra credentials.
// This URL is sensitive, it must never be logged.
func (h *EvaluateCtrl) buildEventStreams(r *http.Request) []model.OFREPEventStream {
	apiKey := helper.APIKey(r)
	if apiKey == "" {
		return h.eventStream.defaultStreams
	}

	return []model.OFREPEventStream{{
		Type:               "sse",
		URL:                h.sseURLKeyPrefix + url.QueryEscape(apiKey),
		InactivityDelaySec: h.eventStream.inactivityDelaySec,
	}}
}

func assertOFREPEvaluateRequest(
	ofrepEvalReq *model.OFREPEvalFlagRequest,
) *model.OFREPCommonResponseError {
	if ofrepEvalReq.Context == nil {
		return NewOFREPCommonError(flagdef.ErrorCodeInvalidContext,
			"Semaphore requires an evaluation context in the request.")
	}

	// An empty context object is allowed since the evaluation context is optional.
	// If the context does not have any targetingKey, this is fine since the core
	// evaluation logic will handle if it is required or not.

	return nil
}

func evaluationContextFromOFREPRequest(req *model.OFREPEvalFlagRequest) (ffcontext.EvaluationContext, error) {
	if req == nil || req.Context == nil {
		return ffcontext.EvaluationContext{}, NewOFREPCommonError(
			flagdef.ErrorCodeInvalidContext,
			"Semaphore has received an invalid context.")
	}

	ctx := req.Context

	// targetingKey is optional, it is only required if the flag needs bucketing and
	// the check is done in the core evaluation logic.
	// If we don't have a targetingKey, we return an empty string.
	targetingKey := ""
	if key, ok := ctx["targetingKey"].(string); ok {
		targetingKey = key
	}

	// Create evaluation context (empty targeting key is allowed)
	evalCtx := evalcore.ConvertEvaluationCtxFromRequest(targetingKey, ctx)

	return evalCtx, nil
}

// ofrepValue clears the evaluated value when a flag is disabled or errored so OFREP
// responses omit "value" instead of serializing "value": null.
func ofrepValue(reason string, value any) any {
	if reason == flagdef.ReasonError || reason == flagdef.ReasonDisabled {
		return nil
	}

	return value
}

// countEvaluation counts a served evaluation: no client received the answer of a request that ended, so it is not
// counted.
func (h *EvaluateCtrl) countEvaluation(
	ctx context.Context, flagset service.FlagSet, flagKey string, code flagdef.ErrorCode,
) {
	if ctx.Err() != nil {
		return
	}

	if code == flagdef.ErrorCodeFlagNotFound {
		h.metrics.IncFlagNotFoundEvaluation()

		return
	}

	// the series that the flag set resolved when it was built, else the name
	if counters := flagset.Capabilities().Counters; counters != nil && counters.CountEvaluation(flagKey) {
		return
	}

	h.metrics.IncFlagEvaluation(flagKey)
}

// countUsage counts a served answer that holds the flag, for the usage records: no client received the answer of a
// request that ended, so it is not counted. A flag that the flag set does not hold is not usage.
func countUsage(ctx context.Context, flagset service.FlagSet, flagKey string) {
	if ctx.Err() != nil {
		return
	}

	if usage := flagset.Capabilities().Usage; usage != nil {
		usage.CountUsage(flagKey)
	}
}

// countUsageList counts a served answer that holds the listed flags (every flag when the list is empty).
func countUsageList(flagset service.FlagSet, flagList []string) {
	if usage := flagset.Capabilities().Usage; usage != nil {
		usage.CountUsageList(flagList)
	}
}

// ErrBodyTooLarge is the error of a request body larger than the limit of the controller (see [WithMaxBodyBytes]).
var ErrBodyTooLarge = errors.New("the request body is too large")

// flagSetError turns the failure to find the flag set of a request into the error to send. A key that
// authenticated and is an admin key may not evaluate flags: the client is forbidden to. Every other failure keeps
// its own status.
func flagSetError(err *helper.HTTPError) error {
	if errors.Is(err, service.ErrAdminKey) {
		return fmt.Errorf("refusing the key: %w", helper.NewHTTPError(http.StatusForbidden,
			"the API key does not give access to a flag set"))
	}

	return err
}

// writeJSON sends v as the JSON body of the response, with the status code.
func writeJSON(w http.ResponseWriter, code int, v any) error {
	err := helper.WriteJSON(w, code, v)
	if err != nil {
		return fmt.Errorf("writing the OFREP response: %w", err)
	}

	return nil
}

// bulkMetadata is the metadata of a flag of a bulk evaluation: the metadata of the evaluation, and the segment
// status when the lookups were not healthy, unless the Semaphore metadata is disabled. The metadata of the flag is
// not changed. A flag with no metadata of its own to write beyond the name of the rule gets the keys of the relay as
// the fields of a [model.RelayMetadata]: no map is built.
func (h *EvaluateCtrl) bulkMetadata(val *flagstate.FlagState) (map[string]any, model.RelayMetadata) {
	metadata := val.Metadata
	owned := false
	defaultRule, status := h.bulkKeys(val)

	if defaultRule || status != model.SegmentStatusNone {
		name, relayOnly := relayKeysOnly(metadata)
		if relayOnly {
			return nil, model.RelayMetadata{
				EvaluatedRuleName: name, DefaultRule: defaultRule, SegmentStatus: status,
			}
		}

		metadata = withBulkKeys(val, defaultRule)
		owned = true
	}

	return documentMetadata(metadata, owned), model.RelayMetadata{}
}

// bulkKeys is what a bulk answer adds to the metadata of a flag: whether the default rule answered after the
// targeting rules, and the status of the segment lookups when they were not healthy. It adds nothing when the Semaphore
// metadata is disabled.
func (h *EvaluateCtrl) bulkKeys(val *flagstate.FlagState) (bool, model.SegmentStatus) {
	if h.legacyMetadataOnly {
		return false, model.SegmentStatusNone
	}

	return val.Reason == flagdef.ReasonDefault, reportedStatus(val.SegmentStatus)
}

// bulkKeyCount is the number of keys that a bulk answer can add to the metadata of a flag.
const bulkKeyCount = 2

// withBulkKeys is the metadata of a state with the keys of a bulk answer, in one copy: the map of a state can be
// shared by its flag, so the keys go into a copy that belongs to the answer, made once whatever keys it adds.
func withBulkKeys(val *flagstate.FlagState, defaultRule bool) map[string]any {
	metadata := flagstate.CopyMetadata(val.Metadata, bulkKeyCount)
	metadata = flagstate.SetSegmentStatus(metadata, val.SegmentStatus)

	if defaultRule {
		metadata[flagstate.MetadataDefaultRule] = true
	}

	return metadata
}

// bulkErrorDetails is the errorDetails of an entry of a bulk evaluation. A general error of the evaluation names what
// it could not read of the context (the path of a bucketing key): the single evaluation of the same flag answers the
// fixed text, so the entry does too, unless the errors are exposed (the debug level). The other codes keep their text,
// which is the one of the protocol (an empty targeting key, a missing flag).
func (h *EvaluateCtrl) bulkErrorDetails(key string, val *flagstate.FlagState) string {
	if h.exposeErrors || val.ErrorDetails == "" || val.ErrorCode != flagdef.ErrorCodeGeneral {
		return val.ErrorDetails
	}

	return "Error while evaluating the flag: " + key
}

// requestErrorDetails is the errorDetails of a request that could not be read: the text of the error at the debug
// level, else the text that names no internal value (the limit of a body is one: the client may fix it).
func (h *EvaluateCtrl) requestErrorDetails(err error) string {
	if errors.Is(err, ErrBodyTooLarge) {
		return err.Error()
	}

	return helper.ErrorText(err, h.exposeErrors)
}
