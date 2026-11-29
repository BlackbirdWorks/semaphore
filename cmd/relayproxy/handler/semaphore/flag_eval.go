package semaphore

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmdhelpers/configfile"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	coremodel "github.com/blackbirdworks/semaphore/modules/core/model"
)

var (
	errImpossibleToFindThe = errors.New("impossible to find the flag key in the URL")
)

// FlagEval is the controller for the /v1/feature/{flagKey}/eval endpoint.
type FlagEval struct {
	flagsetMngr service.FlagSetResolver
	metrics     *metric.Metrics
}

// NewFlagEval initializes the controller for the /v1/feature/{flagKey}/eval endpoint.
func NewFlagEval(flagsetMngr service.FlagSetResolver, metrics *metric.Metrics) *FlagEval {
	return &FlagEval{
		flagsetMngr: flagsetMngr,
		metrics:     metrics,
	}
}

// Handler is the entry point for the flag eval endpoint.
func (h *FlagEval) Handler(w http.ResponseWriter, r *http.Request) error {
	flagKey := r.PathValue("flagKey")
	if flagKey == "" {
		return errImpossibleToFindThe
	}

	reqBody := new(model.EvalFlagRequest)

	err := helper.BindBody(r, reqBody)
	if err != nil {
		return fmt.Errorf("reading the request of the flag evaluation: %w", err)
	}

	// validation that we have a reqBody key
	assertErr := assertRequest(&reqBody.AllFlagRequest)
	if assertErr != nil {
		return assertErr
	}

	evaluationCtx, err := evaluationContextFromRequest(&reqBody.AllFlagRequest)
	if err != nil {
		return err
	}

	tracer := otel.GetTracerProvider().Tracer(configfile.OtelTracerName)

	ctx, span := tracer.Start(r.Context(), "flagEvaluation")
	defer span.End()

	flagset, httpErr := helper.RequestFlagSet(ctx, h.flagsetMngr, helper.APIKey(r))
	if httpErr != nil {
		return fmt.Errorf("getting the flag set of the flag evaluation: %w", httpErr)
	}

	flagValue, _ := flagset.RawVariation(ctx, flagKey, evaluationCtx, reqBody.DefaultValue)
	if flagValue.ErrorCode == flagdef.ErrorCodeFlagNotFound {
		if ctx.Err() == nil {
			h.metrics.IncFlagNotFoundEvaluation()
		}
	} else if ctx.Err() == nil {
		// no client received the answer of a request that ended: it is not a served evaluation
		h.metrics.IncFlagEvaluation(flagKey)
	}

	// a span that is not recording drops its attributes: the value is not formatted for it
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
			// we convert to string because there is no attribute for interface{}
			attribute.String("flagEvaluation.value", fmt.Sprintf("%v", flagValue.Value)),
		)

		// the name lookup only feeds an attribute
		flagsetName, flagSetNameErr := h.flagsetMngr.FlagSetName(helper.APIKey(r))
		if flagSetNameErr == nil {
			span.SetAttributes(attribute.String("flagEvaluation.flagSetName", flagsetName))
		}
	}

	flagValue.Metadata = flagstate.WithSegmentStatus(flagValue.Metadata, flagValue.SegmentStatus)

	// the encoding of the value that the flag set made when it was loaded, in place of the value (the result is the
	// request's own copy: the flag is not touched)
	enc, _ := flagset.(service.ValueEncoder)
	flagValue.Value = helper.EncodedOr(enc, flagKey, flagValue.VariationType, flagValue.Reason, flagValue.Value)

	var body any = flagValue
	if stored, ok := flagValue.Value.(flagstate.EncodedValue); ok {
		body = newStoredEval(&flagValue, stored)
	}

	werr := helper.WriteJSON(w, http.StatusOK, body)
	if werr != nil {
		return fmt.Errorf("writing the response of the flag evaluation: %w", werr)
	}

	return nil
}

// storedEval is the answer of the evaluation of a flag whose value is a stored encoding. It writes the fields, tags and
// order of [coremodel.RawVarResult] with the stored bytes as the value: a value that is boxed in an interface and has a
// type of its own costs the encoder one allocation more than raw bytes.
type storedEval struct {
	result *coremodel.RawVarResult
	stored flagstate.EncodedValue
}

// newStoredEval is the stored form of the answer, a pointer so that the encoder does not copy it.
func newStoredEval(result *coremodel.RawVarResult, stored flagstate.EncodedValue) *storedEval {
	return &storedEval{result: result, stored: stored}
}

// MarshalJSONTo is the streaming method that encoding/json calls (see [flagstate.ObjectWriter]).
func (e *storedEval) MarshalJSONTo(enc *jsontext.Encoder) error {
	r := e.result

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
		w.Any(r.Metadata)
	}

	err := w.End()
	if err != nil {
		return fmt.Errorf("encoding the evaluation of a flag: %w", err)
	}

	return nil
}
