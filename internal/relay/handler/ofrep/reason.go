package ofrep

import (
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// ofrepReason maps an internal engine resolution reason to the OFREP 0.4.0
// evaluationSuccess.properties.reason enum (STATIC, TARGETING_MATCH, SPLIT, DISABLED, UNKNOWN): the enum is closed, so
// the engine's DEFAULT (what GO Feature Flag sends) is not in it.
//
// DEFAULT is the answer of the default rule of a flag that has targeting rules, none of which matched. The OpenFeature
// definitions give STATIC to a value with no dynamic evaluation, which is false here (the context was evaluated
// against the rules, and another context can get another value), and TARGETING_MATCH to the result of a dynamic
// evaluation, such as a rule or user targeting, which is true. A flag with no rules at all stays STATIC. The answer
// carries the metadata key [MetadataDefaultRule], so a client can tell it from the match of a rule.
func ofrepReason(reason flagdef.ResolutionReason) string {
	switch reason {
	case flagdef.ReasonStatic:
		return flagdef.ReasonStatic
	case flagdef.ReasonTargetingMatch, flagdef.ReasonDefault:
		return flagdef.ReasonTargetingMatch
	case flagdef.ReasonSplit, flagdef.ReasonTargetingMatchSplit:
		return flagdef.ReasonSplit
	case flagdef.ReasonDisabled:
		return flagdef.ReasonDisabled
	default:
		// ReasonUnknown, ReasonOffline, ReasonError, and any unrecognized reason map to UNKNOWN.
		return flagdef.ReasonUnknown
	}
}

// ofrepBulkReason maps an engine resolution reason for a bulk evaluation item.
// Failed bulk items serialize as evaluationFailure (matching on errorCode), so ReasonError stays ERROR.
func ofrepBulkReason(reason flagdef.ResolutionReason) string {
	if reason == flagdef.ReasonError {
		return flagdef.ReasonError
	}

	return ofrepReason(reason)
}
