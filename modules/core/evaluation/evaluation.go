package evaluation

// This package is moved from the modules/evaluation package to the modules/core package.
// It will be now part of the modules/core package.
// The old package is still available for backward compatibility, but will not be maintained anymore.
import (
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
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

	convertedValue := convertNumber[T](flagValue)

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
				TrackEvents:   resolutionDetails.EffectiveTrackEvents(targetFlag.IsTrackEvents()),
				Version:       resolutionDetails.EffectiveVersion(targetFlag.GetVersion()),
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
		TrackEvents:   resolutionDetails.EffectiveTrackEvents(targetFlag.IsTrackEvents()),
		Version:       resolutionDetails.EffectiveVersion(targetFlag.GetVersion()),
		Cacheable:     resolutionDetails.Cacheable,
		Metadata:      metadata,
		SegmentStatus: resolutionDetails.SegmentStatus,
		// true for every map that belongs to this result alone: the copy that EvaluateOwned made, and a map that was
		// built for the answer; false for the map that the flag shares with all its answers
		MetadataOwned: metadata != nil && (owned || !resolutionDetails.MetadataShared),
	}, nil
}

// convertNumber is value as the number type that T asks for, when value is a number of another type: a TOML file gives
// int64, a YAML one int and float64, a JSON one float64, and a flag reads as an int or a float64 whichever it is. The
// zero value, not the default, is asked: an untyped evaluation (T is any) keeps the number as it is.
func convertNumber[T model.JSONType](value any) any {
	// a value of the type asked for is returned as it is: converting it would box the number a second time
	if _, ok := value.(T); ok {
		return value
	}

	switch any(*new(T)).(type) {
	case int:
		if number, ok := evalcore.AsInt(value); ok {
			return number
		}
	case float64:
		if number, ok := evalcore.AsFloat(value); ok {
			return number
		}
	}

	return value
}
