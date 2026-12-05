package evalcore

import "github.com/blackbirdworks/semaphore/modules/core/ffcontext"

// ConvertEvaluationCtxFromRequest convert the result of an unmarshal request from the API to a
// ffcontext.EvaluationContext.
//
// The map is ADOPTED, not copied: it is the attribute map of the returned context, and a number that is a whole
// number is replaced by an int in it. The caller gives the map up: it is request memory that nobody else holds, and
// it is not read or written by the caller once the context is built (a read of it sees the converted numbers).
func ConvertEvaluationCtxFromRequest(
	targetingKey string,
	custom map[string]any,
) ffcontext.EvaluationContext {
	// a value that exists is replaced while the map is read: the map does not grow, so the loop is safe
	for key, rawVal := range custom {
		if val, ok := rawVal.(float64); ok && IsIntegral(val) {
			custom[key] = int(val)
		}
	}

	return ffcontext.AdoptEvaluationContext(targetingKey, custom)
}
