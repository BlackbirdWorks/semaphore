package evalcore

import "github.com/blackbirdworks/semaphore/modules/core/ffcontext"

// ConvertEvaluationCtxFromRequest convert the result of an unmarshal request from the API to a
// ffcontext.EvaluationContext.
//
// The map is ADOPTED, not copied: it is the attribute map of the returned context, and a number that is a whole
// number is replaced by an int in it, in the maps inside it as well (down to
// [maxConvertDepth] levels). The caller gives the map up: it is request memory that nobody else holds, and it is not
// read or written by the caller once the context is built (a read of it sees the converted numbers).
func ConvertEvaluationCtxFromRequest(
	targetingKey string,
	custom map[string]any,
) ffcontext.EvaluationContext {
	convertWholeNumbers(custom, 0)

	return ffcontext.AdoptEvaluationContext(targetingKey, custom)
}

// maxConvertDepth is how many levels of maps the conversion goes into: a request that nests deeper keeps its numbers
// as they are below that, and costs no more than this walk.
const maxConvertDepth = 16

// convertWholeNumbers replaces, in place, the whole numbers of the map and of the maps in it by ints. A value that
// exists is replaced while the map is read: the map does not grow, so the loop is safe.
func convertWholeNumbers(values map[string]any, depth int) {
	for key, rawVal := range values {
		switch val := rawVal.(type) {
		case float64:
			if IsIntegral(val) {
				values[key] = int(val)
			}
		case map[string]any:
			if depth < maxConvertDepth {
				convertWholeNumbers(val, depth+1)
			}
		}
	}
}
