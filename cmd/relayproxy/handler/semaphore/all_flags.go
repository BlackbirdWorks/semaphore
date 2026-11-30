package semaphore

import (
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
)

// AllFlags is the controller for the /v1/allflags endpoint.
type AllFlags struct {
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
}

// NewAllFlags initializes the controller for the /v1/allflags endpoint.
func NewAllFlags(flagsetManager service.FlagSetResolver, metrics *metric.Metrics) *AllFlags {
	return &AllFlags{
		flagsetManager: flagsetManager,
		metrics:        metrics,
	}
}

// Handler is the entry point for the allFlags endpoint.
func (h *AllFlags) Handler(w http.ResponseWriter, r *http.Request) error {
	reqBody := new(model.AllFlagRequest)

	err := helper.BindBody(r, reqBody)
	if err != nil {
		return fmt.Errorf("reading the request of all flags: %w", err)
	}
	// validation that we have a reqBody key
	assertErr := assertRequest(reqBody)
	if assertErr != nil {
		return assertErr
	}

	evaluationCtx, err := evaluationContextFromRequest(reqBody)
	if err != nil {
		return err
	}

	tracer := otel.GetTracerProvider().Tracer(configfile.OtelTracerName)

	ctx, span := tracer.Start(r.Context(), "AllFlagsState")
	defer span.End()

	flagset, httpErr := helper.RequestFlagSet(ctx, h.flagsetManager, helper.APIKey(r))
	if httpErr != nil {
		return fmt.Errorf("getting the flag set of all flags: %w", httpErr)
	}

	var allFlags flagstate.AllFlags
	if len(evaluationCtx.ExtractGOFFProtectedFields().FlagList) > 0 {
		// if we have a list of flags to evaluate in the evaluation context, we evaluate only those flags.
		allFlags = flagset.GetFlagStates(
			ctx,
			evaluationCtx,
			evaluationCtx.ExtractGOFFProtectedFields().FlagList,
		)
	} else {
		allFlags = flagset.AllFlagsState(ctx, evaluationCtx)
	}

	flagNames := make([]string, 0, len(allFlags.GetFlags()))
	for key := range allFlags.GetFlags() {
		flagNames = append(flagNames, key)
	}

	if ctx.Err() == nil {
		h.metrics.IncAllFlag(flagNames...)
	}

	span.SetAttributes(
		attribute.Bool("AllFlagsState.valid", allFlags.IsValid()),
		attribute.Int("AllFlagsState.numberEvaluation", len(allFlags.GetFlags())),
	)

	// the encodings that the flag set made when it was loaded, in place of the values of the states (the states are
	// the request's own: the flags are not touched)
	if enc := flagset.Capabilities().Values; enc != nil {
		encodeValues(enc, allFlags.GetFlags())
	}

	werr := helper.WriteJSON(w, http.StatusOK, allFlags)
	if werr != nil {
		return fmt.Errorf("writing the response of all flags: %w", werr)
	}

	return nil
}

// encodeValues replaces the object and array values of the states with the encodings that the flag set stored.
func encodeValues(enc service.ValueEncoder, states map[string]flagstate.FlagState) {
	for key, state := range states {
		spliced := helper.EncodedOr(enc, key, state.VariationType, state.Reason, state.Value)
		if _, replaced := spliced.(flagstate.EncodedValue); replaced {
			state.Value = spliced
			states[key] = state
		}
	}
}
