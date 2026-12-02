package flagdef

import (
	jsonv2 "encoding/json/v2"
	"math"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	falseLiteral = "false"
	null         = "null"
)

// isJSONLogicTruthy treats false, null, "", 0 and [] as falsy, as per the JsonLogic spec.
func isJSONLogicTruthy(result any) bool {
	switch val := result.(type) {
	case nil:
		return false
	case bool:
		return val
	case string:
		return val != ""
	}

	// Other results are checked through JSON like jsonlogic.Apply did, so NaN and ±Inf are falsy.
	encoded, err := jsonv2.Marshal(result, jsonkit.Wire())
	if err != nil {
		return false
	}

	switch string(encoded) {
	case falseLiteral, null, `""`, "0", "[]":
		return false
	}

	return true
}

const maxJSONDataDepth = 100

// asJSONData returns v as a JSON round trip would, or false when only a real round trip can tell.
func asJSONData(data any, depth int) (any, bool) {
	if depth > maxJSONDataDepth {
		return nil, false
	}

	switch val := data.(type) {
	case nil, bool:
		return val, true
	case string:
		return val, utf8.ValidString(val)
	case float64:
		return val, !math.IsNaN(val) && !math.IsInf(val, 0)
	case int:
		return float64(val), true
	case int64:
		return float64(val), true
	case int32:
		return float64(val), true
	case map[string]any:
		return asJSONObject(val, depth)
	case []any:
		return asJSONArray(val, depth)
	}

	return nil, false
}

func asJSONObject(val map[string]any, depth int) (any, bool) {
	if val == nil {
		return nil, true
	}

	out := make(map[string]any, len(val))

	for key, elem := range val {
		if !utf8.ValidString(key) {
			return nil, false
		}

		conv, ok := asJSONData(elem, depth+1)
		if !ok {
			return nil, false
		}

		out[key] = conv
	}

	return out, true
}

func asJSONArray(val []any, depth int) (any, bool) {
	if val == nil {
		return nil, true
	}

	out := make([]any, len(val))

	for i, elem := range val {
		conv, ok := asJSONData(elem, depth+1)
		if !ok {
			return nil, false
		}

		out[i] = conv
	}

	return out, true
}
