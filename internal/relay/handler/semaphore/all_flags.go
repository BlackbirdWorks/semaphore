package semaphore

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"net/http"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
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
	// exposeErrors keeps the text of an evaluation error that names internal values (a bucketing key path).
	exposeErrors bool
}

// NewAllFlags initializes the controller for the /v1/allflags endpoint.
func NewAllFlags(flagsetManager service.FlagSetResolver, metrics *metric.Metrics, opts ...Option) *AllFlags {
	return &AllFlags{
		flagsetManager: flagsetManager,
		metrics:        metrics,
		tracing:        TracingOf(opts),
		maxBodyBytes:   MaxBodyBytesOf(opts),

		allowContextDateTime: AllowContextDateTimeOf(opts),
		exposeErrors:         ExposeErrorsOf(opts),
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

	var body []byte

	var werr error

	if ordered := flagset.Capabilities().Ordered; ordered != nil {
		// the flags come in key order and are written as they are evaluated: no table of the states, no sort
		stream := &allFlagsStream{
			values: flagset.Capabilities().Values, keepKeys: h.metrics.ShouldCollectBulkMetrics(),
			exposeErrors: h.exposeErrors,
		}
		stream.each = func() { ordered.EachFlagState(ctx, evaluationCtx, flagList, stream) }

		// the body is complete before the status is sent: a value that cannot be encoded is an error answer
		body, werr = jsonkit.MarshalWireLine(stream)

		h.noteAnswer(ctx, span, flagset, flagList, stream.keys, stream.count, stream.valid)
	} else {
		var allFlags flagstate.AllFlags
		if len(flagList) > 0 {
			// if we have a list of flags to evaluate in the evaluation context, we evaluate only those flags.
			allFlags = flagset.GetFlagStates(ctx, evaluationCtx, flagList)
		} else {
			allFlags = flagset.AllFlagsState(ctx, evaluationCtx)
		}

		states := allFlags.GetFlags()

		for key, state := range states {
			redactEvaluationError(h.exposeErrors, key, state)
		}

		keys := make([]string, 0, len(states))

		for key := range states {
			keys = append(keys, key)
		}

		h.noteAnswer(ctx, span, flagset, flagList, keys, len(states), allFlags.IsValid())

		// the encodings that the flag set made when it was loaded, in place of the values of the states (the states are
		// the request's own: the flags are not touched)
		if enc := flagset.Capabilities().Values; enc != nil {
			encodeValues(enc, states)
		}

		body, werr = jsonkit.MarshalWireLine(allFlags)
	}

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

// noteAnswer counts the call and, when the metric has a series by flag name, each flag of the answer, counts the usage
// of the listed flags and sets the attributes of the span.
func (h *AllFlags) noteAnswer(
	ctx context.Context, span trace.Span, flagset service.FlagSet, flagList, keys []string, count int, valid bool,
) {
	if ctx.Err() == nil {
		h.countBulk(flagset, keys)

		if usage := flagset.Capabilities().Usage; usage != nil {
			usage.CountUsageList(flagList)
		}
	}

	if span.IsRecording() {
		span.SetAttributes(
			attribute.Bool("AllFlagsState.valid", valid),
			attribute.Int("AllFlagsState.numberEvaluation", count),
		)
	}
}

// countBulk counts the call and, when the metric has a series by flag name, each flag of the answer: on the series that
// the flag set resolved when it was built, by name for a flag set that has none.
func (h *AllFlags) countBulk(flagset service.FlagSet, keys []string) {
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

// allFlagsStream is the answer of an ordered flag set: it evaluates the flags and writes each state to the encoder as
// it comes (see [flagstate.AllFlagsWriter]), and keeps what the request notes after the answer.
type allFlagsStream struct {
	// each evaluates the flags and visits each state in turn.
	each     func()
	values   service.ValueEncoder
	writer   flagstate.AllFlagsWriter
	keys     []string
	count    int
	keepKeys bool
	valid    bool
	// exposeErrors keeps the text of an evaluation error that names internal values.
	exposeErrors bool
}

// redactEvaluationError puts the fixed text of the single evaluation in the place of the text of a general evaluation
// error: the path of a bucketing key is internal. The state is the request's own.
func redactEvaluationError(expose bool, key string, state *flagstate.FlagState) {
	if !expose && state.ErrorDetails != "" && state.ErrorCode == flagdef.ErrorCodeGeneral {
		state.ErrorDetails = "Error while evaluating the flag: " + key
	}
}

// MarshalJSONTo evaluates the flags and writes the answer.
func (s *allFlagsStream) MarshalJSONTo(enc *jsontext.Encoder) error {
	s.writer = flagstate.NewAllFlagsWriter(enc)
	s.each()

	err := s.writer.End()
	s.valid = s.writer.Valid()

	if err != nil {
		return fmt.Errorf("writing the all flags answer: %w", err)
	}

	return nil
}

// Expect makes room for the keys, once.
func (s *allFlagsStream) Expect(count int) {
	if s.keepKeys {
		s.keys = slices.Grow(s.keys, count)
	}
}

// Visit writes the state of a flag.
func (s *allFlagsStream) Visit(key string, state *flagstate.FlagState) {
	s.count++

	if s.keepKeys {
		s.keys = append(s.keys, key)
	}

	redactEvaluationError(s.exposeErrors, key, state)

	if s.values != nil {
		spliced := helper.EncodedOr(s.values, key, state.VariationType, state.Reason, state.Value)
		if _, replaced := spliced.(flagstate.EncodedValue); replaced {
			state.Value = spliced
		}
	}

	s.writer.Add(key, state)
}
