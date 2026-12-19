package semaphore

import (
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel/attribute"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// AllFlags is the controller for the /v1/allflags endpoint.
type AllFlags struct {
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
	tracing        tracing.Providers
	// jsonType is the value of the Content-Type header of an answer, made once by [NewAllFlags]: the header map of a
	// response takes the slice as it is (nothing writes into it, and its capacity is one, so an Add copies), where Set
	// would allocate one for each answer. Every controller comes from the constructor.
	jsonType []string
	// maxBodyBytes is the largest request body, zero is the default of [helper.BindBody].
	maxBodyBytes int64
	// allowContextDateTime keeps the currentDateTime that a client sends in its context.
	allowContextDateTime bool
}

// NewAllFlags initializes the controller for the /v1/allflags endpoint.
func NewAllFlags(flagsetManager service.FlagSetResolver, metrics *metric.Metrics, opts ...Option) *AllFlags {
	return &AllFlags{
		flagsetManager: flagsetManager,
		metrics:        metrics,
		tracing:        TracingOf(opts),
		maxBodyBytes:   MaxBodyBytesOf(opts),

		allowContextDateTime: AllowContextDateTimeOf(opts),
		jsonType:             []string{protocol.MIMEApplicationJSON}[:1:1],
	}
}

// Handler is the entry point for the allFlags endpoint.
func (h *AllFlags) Handler(w http.ResponseWriter, r *http.Request) error {
	return h.HandlerResolved(w, r, nil)
}

// HandlerResolved is Handler with the flag set that the authentication resolved (nil for none).
func (h *AllFlags) HandlerResolved(w http.ResponseWriter, r *http.Request, resolved service.FlagSet) error {
	reqBody := new(model.AllFlagRequest)

	err := helper.BindBody(w, r, reqBody, h.maxBodyBytes)
	if err != nil {
		return fmt.Errorf("reading the request of all flags: %w", err)
	}

	stripContextDate(h.allowContextDateTime, reqBody)

	// validation that we have a reqBody key
	assertErr := assertRequest(reqBody)
	if assertErr != nil {
		return assertErr
	}

	evaluationCtx, err := evaluationContextFromRequest(reqBody)
	if err != nil {
		return err
	}

	ctx, span := h.tracing.Tracer().Start(r.Context(), "AllFlagsState")
	defer span.End()

	flagset, httpErr := helper.RequestFlagSetOf(r, resolved, h.flagsetManager)
	if httpErr != nil {
		return fmt.Errorf("getting the flag set of all flags: %w", httpErr)
	}

	// the span of a request that answers many flags has the request headers of the bootstrap
	helper.SpanRequestHeaders(span, flagset, r)

	flagList := evaluationCtx.ExtractProtectedFields().FlagList

	var allFlags flagstate.AllFlags
	if len(flagList) > 0 {
		// if we have a list of flags to evaluate in the evaluation context, we evaluate only those flags.
		allFlags = flagset.GetFlagStates(ctx, evaluationCtx, flagList)
	} else {
		allFlags = flagset.AllFlagsState(ctx, evaluationCtx)
	}

	if ctx.Err() == nil {
		h.countBulk(flagset, allFlags.GetFlags())

		if usage := flagset.Capabilities().Usage; usage != nil {
			usage.CountUsageList(flagList)
		}
	}

	if span.IsRecording() {
		span.SetAttributes(
			attribute.Bool("AllFlagsState.valid", allFlags.IsValid()),
			attribute.Int("AllFlagsState.numberEvaluation", len(allFlags.GetFlags())),
		)
	}

	// the encodings that the flag set made when it was loaded, in place of the values of the states (the states are
	// the request's own: the flags are not touched)
	if enc := flagset.Capabilities().Values; enc != nil {
		encodeValues(enc, allFlags.GetFlags())
	}

	// the body is complete before the status is sent: a value that cannot be encoded is an error answer, not a 200 with
	// an error body
	body, werr := jsonkit.MarshalWireLine(allFlags)
	if werr != nil {
		return fmt.Errorf("writing the response of all flags: %w", werr)
	}

	w.Header()[protocol.HeaderContentType] = h.jsonType
	w.WriteHeader(http.StatusOK)

	//nolint:gosec // G705: application/json body emitted by jsonkit wire encoder
	_, werr = w.Write(body)
	if werr != nil {
		return fmt.Errorf("writing the response of all flags: %w", helper.ResponseSent(werr))
	}

	return nil
}

// encodeValues replaces the object and array values of the states with the encodings that the flag set stored.
func encodeValues(enc service.ValueEncoder, states map[string]*flagstate.FlagState) {
	for key, state := range states {
		spliced := helper.EncodedOr(enc, key, state.VariationType, state.Reason, state.Value)
		if _, replaced := spliced.(flagstate.EncodedValue); replaced {
			state.Value = spliced
		}
	}
}

// countBulk counts the call and, when the metric has a series by flag name, each flag of the answer: on the series that
// the flag set resolved when it was built, by name for a flag set that has none.
func (h *AllFlags) countBulk(flagset service.FlagSet, states map[string]*flagstate.FlagState) {
	h.metrics.IncAllFlagCall()

	if !h.metrics.ShouldCollectBulkMetrics() {
		return
	}

	counters := flagset.Capabilities().Counters

	for key := range states {
		if counters == nil || !counters.CountBulk(key) {
			h.metrics.IncBulkFlag(key)
		}
	}
}
