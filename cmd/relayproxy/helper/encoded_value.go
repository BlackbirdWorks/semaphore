package helper

import (
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// EncodedOr returns what a response puts in a value field for the value of an evaluation: the encoding that the flag
// set stored for the variation when the value is the one of the flag (an object or an array that the evaluation took
// from the variation), else the value itself, which the response encodes. The bytes of both are the same.
//
// A value that is the default of the caller (an error or a disabled flag) is never replaced: it is not the value of
// the variation, whatever the variation is named. A nil enc (a flag set that stores no encodings) returns the value.
func EncodedOr(
	enc service.ValueEncoder, flagKey, variation string, reason flagdef.ResolutionReason, value any,
) any {
	if enc == nil || reason == flagdef.ReasonError || reason == flagdef.ReasonDisabled {
		return value
	}

	switch value.(type) {
	case map[string]any, []any:
	default:
		return value
	}

	if encoded := enc.EncodedValue(flagKey, variation); encoded.Held() {
		return encoded
	}

	return value
}
