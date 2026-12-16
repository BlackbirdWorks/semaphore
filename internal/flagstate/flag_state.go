package flagstate

import (
	"maps"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// FlagState represents the state of an individual feature flag, with regard to a specific user, when it was called.
type FlagState struct { //nolint:govet // fieldalignment: field order is the key order of the CLI and API output
	Value         any                      `json:"value"`
	Timestamp     int64                    `json:"timestamp"`
	VariationType string                   `json:"variationType"`
	TrackEvents   bool                     `json:"trackEvents"`
	Failed        bool                     `json:"-"`
	ErrorCode     flagdef.ErrorCode        `json:"errorCode"`
	ErrorDetails  string                   `json:"errorDetails,omitempty"`
	Reason        flagdef.ResolutionReason `json:"reason"`
	Metadata      map[string]any           `json:"metadata,omitempty"`
	// SegmentStatus is the health of the segment lookups; it is not part of the JSON, see [WithSegmentStatus].
	SegmentStatus segment.Status `json:"-"`
}

// MetadataSegmentStatus is the response metadata key of the health of the segment lookups of an evaluation.
const MetadataSegmentStatus = "semaphore_segmentStatus"

// MetadataWithStatus is the metadata of the state as it is sent: the metadata itself when the segment lookups were
// healthy or there was none, else a copy of the metadata with MetadataSegmentStatus set (the map of a state can be
// shared by the states of its flag).
func (f *FlagState) MetadataWithStatus() map[string]any {
	return WithSegmentStatus(f.Metadata, f.SegmentStatus)
}

// WithSegmentStatus adds the MetadataSegmentStatus key to the metadata of an evaluation whose segment lookups were
// not healthy (STALE, NOT_CONFIGURED or STORE_ERROR). A healthy evaluation, and one with no segment, get the
// metadata back untouched: no copy, no allocation. The map of an answer can be shared by every answer of its flag
// (see CopyMetadata), so a reported status is written into a copy.
func WithSegmentStatus(metadata map[string]any, status segment.Status) map[string]any {
	if !status.Reported() {
		return metadata
	}

	metadata = CopyMetadata(metadata, 1)
	metadata[MetadataSegmentStatus] = statusValue(status)

	return metadata
}

// CopyMetadata returns a new map with the entries of the metadata and room for extra more, never nil. The metadata of
// an answer is shared (the compiled flag builds it once), so a writer adds to a copy, never to the answer's map. The
// values are not copied: the containers inside are shared and read-only.
func CopyMetadata(metadata map[string]any, extra int) map[string]any {
	out := make(map[string]any, len(metadata)+extra)
	maps.Copy(out, metadata)

	return out
}

// FromFlagEvaluationAt builds the state of a flag evaluated at the given instant. Its metadata can be the map that the
// flag shares with all its answers: it is read-only, see [FromFlagEvaluationOwnedAt].
func FromFlagEvaluationAt(evaluatedAt time.Time, key string, evaluationCtx ffcontext.Context,
	flagCtx flagdef.Context, currentFlag flagdef.Flag) FlagState {
	return fromEvaluation(evaluatedAt, key, evaluationCtx, flagCtx, currentFlag, false)
}

// FromFlagEvaluationOwnedAt is [FromFlagEvaluationAt] for a caller that hands the state out: its metadata belongs to
// the caller (a map that the flag shares is copied once).
func FromFlagEvaluationOwnedAt(evaluatedAt time.Time, key string, evaluationCtx ffcontext.Context,
	flagCtx flagdef.Context, currentFlag flagdef.Flag) FlagState {
	return fromEvaluation(evaluatedAt, key, evaluationCtx, flagCtx, currentFlag, true)
}

func fromEvaluation(evaluatedAt time.Time, key string, evaluationCtx ffcontext.Context,
	flagCtx flagdef.Context, currentFlag flagdef.Flag, owned bool) FlagState {
	flagValue, resolutionDetails := currentFlag.Value(key, evaluationCtx, flagCtx)
	if owned {
		resolutionDetails.Metadata = resolutionDetails.OwnedMetadata()
	}

	// if the flag is disabled, we are ignoring it.
	if resolutionDetails.Reason == flagdef.ReasonDisabled {
		return FlagState{
			Value:         nil,
			Timestamp:     evaluatedAt.Unix(),
			VariationType: "",
			TrackEvents:   currentFlag.IsTrackEvents(),
			Failed:        resolutionDetails.ErrorCode != "",
			ErrorCode:     resolutionDetails.ErrorCode,
			ErrorDetails:  resolutionDetails.ErrorMessage,
			Reason:        resolutionDetails.Reason,
			Metadata:      resolutionDetails.Metadata,
			SegmentStatus: resolutionDetails.SegmentStatus,
		}
	}

	if resolutionDetails.Reason == flagdef.ReasonError {
		return FlagState{
			Value:         nil,
			Timestamp:     evaluatedAt.Unix(),
			VariationType: "",
			TrackEvents:   currentFlag.IsTrackEvents(),
			Failed:        resolutionDetails.ErrorCode != "",
			ErrorCode:     resolutionDetails.ErrorCode,
			ErrorDetails:  resolutionDetails.ErrorMessage,
			Reason:        resolutionDetails.Reason,
			Metadata:      resolutionDetails.Metadata,
			SegmentStatus: resolutionDetails.SegmentStatus,
		}
	}

	switch v := flagValue; v.(type) {
	case int, int64, uint64, float64, bool, string, []any, map[string]any:
		return FlagState{
			Value:         v,
			Timestamp:     evaluatedAt.Unix(),
			VariationType: resolutionDetails.Variant,
			TrackEvents:   currentFlag.IsTrackEvents(),
			Failed:        resolutionDetails.ErrorCode != "",
			ErrorCode:     resolutionDetails.ErrorCode,
			ErrorDetails:  resolutionDetails.ErrorMessage,
			Reason:        resolutionDetails.Reason,
			Metadata:      resolutionDetails.Metadata,
			SegmentStatus: resolutionDetails.SegmentStatus,
		}

	default:
		defaultVariationName := flagdef.VariationSDKDefault
		defaultVariationValue := currentFlag.GetVariationValue(defaultVariationName)

		return FlagState{
			Value:         defaultVariationValue,
			Timestamp:     evaluatedAt.Unix(),
			VariationType: defaultVariationName,
			TrackEvents:   currentFlag.IsTrackEvents(),
			Failed:        true,
			ErrorCode:     flagdef.ErrorCodeTypeMismatch,
			ErrorDetails:  resolutionDetails.ErrorMessage,
			Reason:        flagdef.ReasonError,
			Metadata:      resolutionDetails.Metadata,
			SegmentStatus: resolutionDetails.SegmentStatus,
		}
	}
}

// statusValue is the name of a reported status as a value of the metadata: a constant for each, so putting it in the
// map does not allocate.
func statusValue(status segment.Status) any {
	switch status {
	case segment.StatusStale:
		return "STALE"
	case segment.StatusNotConfigured:
		return "NOT_CONFIGURED"
	case segment.StatusStoreError:
		return "STORE_ERROR"
	case segment.StatusNone, segment.StatusHealthy:
	}

	return ""
}

// MetadataDefaultRule is the response metadata key of an OFREP answer that the default rule gave after the targeting
// rules of the flag were evaluated and none matched.
const MetadataDefaultRule = "semaphore_defaultRule"

// WithDefaultRule adds the MetadataDefaultRule key to the metadata of an answer. The map of an answer can be shared by
// every answer of its flag (see CopyMetadata), so the key is written into a copy.
func WithDefaultRule(metadata map[string]any) map[string]any {
	metadata = CopyMetadata(metadata, 1)
	metadata[MetadataDefaultRule] = true

	return metadata
}
