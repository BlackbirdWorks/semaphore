package semaphore

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel/attribute"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var (
	errImpossibleToFindThe = errors.New("impossible to find the flag key in the URL")
)

// FlagEval is the controller for the /v1/feature/{flagKey}/eval endpoint.
type FlagEval struct {
	flagsetMngr service.FlagSetResolver
	metrics     *metric.Metrics
	tracing     tracing.Providers
	// maxBodyBytes is the largest request body, zero is the default of [helper.BindBody].
	maxBodyBytes int64
	// exposeErrors keeps the text of an evaluation error that names internal values (a bucketing key path).
	exposeErrors bool
	// allowContextDateTime keeps the currentDateTime that a client sends in its context.
	allowContextDateTime bool
}

// NewFlagEval initializes the controller for the /v1/feature/{flagKey}/eval endpoint.
func NewFlagEval(flagsetMngr service.FlagSetResolver, metrics *metric.Metrics, opts ...Option) *FlagEval {
	return &FlagEval{
		flagsetMngr:  flagsetMngr,
		metrics:      metrics,
		tracing:      TracingOf(opts),
		maxBodyBytes: MaxBodyBytesOf(opts),
		exposeErrors: ExposeErrorsOf(opts),

		allowContextDateTime: AllowContextDateTimeOf(opts),
	}
}

// Handler is the entry point for the flag eval endpoint.
func (h *FlagEval) Handler(w http.ResponseWriter, r *http.Request) error {
	return h.HandlerResolved(w, r, nil)
}

// HandlerResolved is Handler with the flag set that the authentication resolved (nil for none).
func (h *FlagEval) HandlerResolved(w http.ResponseWriter, r *http.Request, resolved service.FlagSet) error {
	flagKey := r.PathValue("flagKey")
	if flagKey == "" {
		return errImpossibleToFindThe
	}

	reqBody := new(model.EvalFlagRequest)

	err := helper.BindBody(w, r, reqBody, h.maxBodyBytes)
	if err != nil {
		return fmt.Errorf("reading the request of the flag evaluation: %w", err)
	}

	stripContextDate(h.allowContextDateTime, &reqBody.AllFlagRequest)

	// validation that we have a reqBody key
	assertErr := assertRequest(&reqBody.AllFlagRequest)
	if assertErr != nil {
		return assertErr
	}

	evaluationCtx, err := evaluationContextFromRequest(&reqBody.AllFlagRequest)
	if err != nil {
		return err
	}

	ctx, span := h.tracing.Tracer().Start(r.Context(), "flagEvaluation")
	defer span.End()

	flagset, httpErr := helper.RequestFlagSetOf(r, resolved, h.flagsetMngr)
	if httpErr != nil {
		return fmt.Errorf("getting the flag set of the flag evaluation: %w", httpErr)
	}

	flagValue, _ := flagset.RawVariation(ctx, flagKey, evaluationCtx, reqBody.DefaultValue)
	h.countEvaluation(ctx, flagset, flagKey, flagValue.ErrorCode)
	countUsage(ctx, flagset, flagKey)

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

		// the name lookup only feeds an attribute
		flagsetName, flagSetNameErr := h.flagsetMngr.FlagSetName(helper.APIKey(r))
		if flagSetNameErr == nil {
			span.SetAttributes(attribute.String("flagEvaluation.flagSetName", flagsetName))
		}
	}

	helper.SpanFlagAttributes(span, flagset, flagKey, r, flagValue.Metadata)

	flagValue.Metadata = flagstate.WithSegmentStatus(flagValue.Metadata, flagValue.SegmentStatus)

	// the single OFREP evaluation of the same flag answers this fixed text: the path of a bucketing key is internal
	if !h.exposeErrors && flagValue.ErrorDetails != "" && flagValue.ErrorCode == flagdef.ErrorCodeGeneral {
		flagValue.ErrorDetails = "Error while evaluating the flag: " + flagKey
	}

	// the encoding of the value that the flag set made when it was loaded, in place of the value (the result is the
	// request's own copy: the flag is not touched)
	enc := flagset.Capabilities().Values
	flagValue.Value = helper.EncodedOr(enc, flagKey, flagValue.VariationType, flagValue.Reason, flagValue.Value)

	var body any = flagValue
	if stored, ok := flagValue.Value.(flagstate.EncodedValue); ok {
		body = &storedEval{result: flagValue, stored: stored}
	}

	werr := helper.WriteJSON(w, http.StatusOK, body)
	if werr != nil {
		return fmt.Errorf("writing the response of the flag evaluation: %w", werr)
	}

	return nil
}

// storedEval is the answer of the evaluation of a flag whose value is a stored encoding. It writes the fields, tags and
// order of [coremodel.RawVarResult] with the stored bytes as the value: a value that is boxed in an interface and has a
// type of its own costs the encoder one allocation more than raw bytes. It holds a copy of the result: a pointer to the
// result of the handler would move that result to the heap for every request, stored value or not.
type storedEval struct {
	stored flagstate.EncodedValue
	result coremodel.RawVarResult
}

// MarshalJSONTo is the streaming method that encoding/json calls (see [flagstate.ObjectWriter]).
func (e *storedEval) MarshalJSONTo(enc *jsontext.Encoder) error {
	r := &e.result

	w := flagstate.NewObjectWriter(enc)
	w.Key("trackEvents")
	w.Bool(r.TrackEvents)
	w.Key("variationType")
	w.String(r.VariationType)
	w.Key("failed")
	w.Bool(r.Failed)
	w.Key("version")
	w.String(r.Version)
	w.Key("reason")
	w.String(r.Reason)
	w.Key("errorCode")
	w.String(r.ErrorCode)

	if r.ErrorDetails != "" {
		w.Key("errorDetails")
		w.String(r.ErrorDetails)
	}

	w.Key("value")
	w.Raw(e.stored.Raw())
	w.Key("cacheable")
	w.Bool(r.Cacheable)

	if len(r.Metadata) > 0 {
		w.Key("metadata")
		w.Map(r.Metadata)
	}

	err := w.End()
	if err != nil {
		return fmt.Errorf("encoding the evaluation of a flag: %w", err)
	}

	return nil
}

// countEvaluation counts a served evaluation: no client received the answer of a request that ended, so it is not
// counted. A flag that is not found is counted in one series, any other on the series that the flag set resolved when
// it was built, else by name.
func (h *FlagEval) countEvaluation(
	ctx context.Context, flagset service.FlagSet, flagKey string, code flagdef.ErrorCode,
) {
	if ctx.Err() != nil {
		return
	}

	if code == flagdef.ErrorCodeFlagNotFound {
		h.metrics.IncFlagNotFoundEvaluation()

		return
	}

	if counters := flagset.Capabilities().Counters; counters == nil || !counters.CountEvaluation(flagKey) {
		h.metrics.IncFlagEvaluation(flagKey)
	}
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
