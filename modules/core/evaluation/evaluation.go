package evaluation

// This package is moved from the modules/evaluation package to the modules/core package.
// It will be now part of the modules/core package.
// The old package is still available for backward compatibility, but will not be maintained anymore.
import (
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

var errWrongVariationUsed = errors.New("wrong variation used for flag")

// Evaluate evaluates the flag against the evaluation context and returns the variation result. The metadata of the
// result can be the map that the flag shares with all its answers: it is read-only, a caller that writes to it or hands
// it out uses [EvaluateOwned].
func Evaluate[T model.JSONType](
	targetFlag flagdef.Flag,
	flagKey string,
	evaluationCtx ffcontext.Context,
	flagCtx flagdef.Context,
	sdkDefaultValue T) (model.VariationResult[T], error) {
	return evaluateFlag(targetFlag, flagKey, evaluationCtx, flagCtx, sdkDefaultValue, false)
}

// EvaluateOwned is [Evaluate] for a caller that hands the result out: the metadata of the result belongs to the caller.
// A map that the flag shares is copied once (a shared map holds no object or list); any other map is the caller's
// already.
func EvaluateOwned[T model.JSONType](
	targetFlag flagdef.Flag,
	flagKey string,
	evaluationCtx ffcontext.Context,
	flagCtx flagdef.Context,
	sdkDefaultValue T) (model.VariationResult[T], error) {
	return evaluateFlag(targetFlag, flagKey, evaluationCtx, flagCtx, sdkDefaultValue, true)
}

// evaluateFlag is the evaluation of both entry points: with owned, a metadata map that the flag shares is copied. It
// is one function, not two stacked calls, so that the result is built once.
func evaluateFlag[T model.JSONType](
	targetFlag flagdef.Flag,
	flagKey string,
	evaluationCtx ffcontext.Context,
	flagCtx flagdef.Context,
	sdkDefaultValue T,
	owned bool) (model.VariationResult[T], error) {
	flagValue, resolutionDetails := targetFlag.Value(flagKey, evaluationCtx, flagCtx)

	var convertedValue any

	switch value := flagValue.(type) {
	case float64:
		// this part ensures that we convert float64 value into int if we call IntVariation on a float64 value. The zero
		// value, not the default, is asked: an untyped evaluation (T is any) keeps the float whatever the default is.
		if _, isInt := any(*new(T)).(int); isInt {
			convertedValue = int(value)
		} else {
			convertedValue = value
		}
	default:
		convertedValue = value
	}

	var typedValue T

	switch val := convertedValue.(type) {
	case T:
		typedValue = val
	default:
		if val != nil {
			return model.VariationResult[T]{
				MetadataOwned: false,
				Value:         sdkDefaultValue,
				VariationType: flagdef.VariationSDKDefault,
				Reason:        flagdef.ReasonError,
				ErrorCode:     flagdef.ErrorCodeTypeMismatch,
				ErrorDetails:  "",
				Failed:        true,
				TrackEvents:   targetFlag.IsTrackEvents(),
				Version:       targetFlag.GetVersion(),
				Metadata:      flagdef.CloneMetadata(targetFlag.GetMetadata()),
				Cacheable:     false,
				SegmentStatus: segment.StatusNone,
			}, fmt.Errorf("%w %v", errWrongVariationUsed, flagKey)
		}
	}

	metadata := resolutionDetails.Metadata
	if owned {
		metadata = resolutionDetails.OwnedMetadata()
	}

	return model.VariationResult[T]{
		Value:         typedValue,
		VariationType: resolutionDetails.Variant,
		Reason:        resolutionDetails.Reason,
		ErrorCode:     resolutionDetails.ErrorCode,
		ErrorDetails:  resolutionDetails.ErrorMessage,
		Failed:        resolutionDetails.ErrorCode != "",
		TrackEvents:   targetFlag.IsTrackEvents(),
		Version:       targetFlag.GetVersion(),
		Cacheable:     resolutionDetails.Cacheable,
		Metadata:      metadata,
		SegmentStatus: resolutionDetails.SegmentStatus,
		// true for every map that belongs to this result alone: the copy that EvaluateOwned made, and a map that was
		// built for the answer; false for the map that the flag shares with all its answers
		MetadataOwned: metadata != nil && (owned || !resolutionDetails.MetadataShared),
	}, nil
}
