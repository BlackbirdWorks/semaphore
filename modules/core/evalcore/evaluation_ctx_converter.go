package evalcore

import (
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// maxConvertDepth is how many levels of maps and lists the conversion goes into. It is a bound on a hostile request:
// a value nested deeper than that is left as it is (a float64, without an error, a log or a count: the normal request
// pays nothing for it), and costs no more than this walk.
const maxConvertDepth = 16

// ConvertEvaluationCtxFromRequest convert the result of an unmarshal request from the API to a
// ffcontext.EvaluationContext.
//
// The map is ADOPTED, not copied: it is the attribute map of the returned context, and a number that is a whole
// number is replaced by an int in it, in the maps and lists inside it as well (down to [maxConvertDepth] levels:
// below that, numbers are left as they are). The caller gives the map up: it is request memory that nobody else
// holds, and it is not read or written by the caller once the context is built (a read of it sees the converted
// numbers).
func ConvertEvaluationCtxFromRequest(
	targetingKey string,
	custom map[string]any,
) ffcontext.EvaluationContext {
	convertWholeNumbers(custom, 0)

	return ffcontext.AdoptEvaluationContext(targetingKey, custom)
}

// convertWholeNumbers replaces, in place, the whole numbers of the map and of the maps and lists in it by ints. A value
// that exists is replaced while the map is read: the map does not grow, so the loop is safe. Nothing is allocated for a
// value that stays as it is.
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
		case []any:
			if depth < maxConvertDepth {
				convertWholeNumbersInList(val, depth+1)
			}
		}
	}
}

// convertWholeNumbersInList is convertWholeNumbers for the elements of a list.
func convertWholeNumbersInList(values []any, depth int) {
	for i, rawVal := range values {
		switch val := rawVal.(type) {
		case float64:
			if IsIntegral(val) {
				values[i] = int(val)
			}
		case map[string]any:
			if depth < maxConvertDepth {
				convertWholeNumbers(val, depth+1)
			}
		case []any:
			if depth < maxConvertDepth {
				convertWholeNumbersInList(val, depth+1)
			}
		}
	}
}
