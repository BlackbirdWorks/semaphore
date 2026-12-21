package flagdef

import (
	"math"
	"sync"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	falseLiteral = "false"
	null         = "null"
)

const maxJSONDataDepth = 100

// reservedAttributes is the room kept in the map for the names that are not custom attributes.
const reservedAttributes = 3

// jsonDataMemo is the JSON form of the attribute map of an immutable set of attributes (a prepared context, or one
// snapshot of it), made at the first use and shared, read only, by every flag that is evaluated with it.
type jsonDataMemo struct {
	data any
	once sync.Once
	ok   bool
}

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
	encoded, err := jsonkit.Marshal(result)
	if err != nil {
		return false
	}

	switch string(encoded) {
	case falseLiteral, null, `""`, "0", "[]":
		return false
	}

	return true
}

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

// asJSONAttributes is asJSONData of the map that [evalcore.AttributeMap] makes of the parts of a context, built in one
// pass: the custom attributes are converted into the result as they are read, and the anonymous status and the
// targeting key are set on top of them, so the map of the queries is not built and copied.
func asJSONAttributes(custom map[string]any, key string, anonymous bool) (any, bool) {
	if !utf8.ValidString(key) {
		return nil, false
	}

	out := make(map[string]any, len(custom)+reservedAttributes)

	for name, elem := range custom {
		if !utf8.ValidString(name) {
			return nil, false
		}

		if evalcore.IsReservedAttribute(name) {
			// replaced below, as [evalcore.AttributeMap] does: its value is never read, so it is not converted
			continue
		}

		conv, ok := asJSONData(elem, 1)
		if !ok {
			return nil, false
		}

		out[name] = conv
	}

	out[evalcore.AnonymousAttribute] = anonymous
	// one box for both entries
	boxed := any(key)
	out[evalcore.KeyAttribute] = boxed
	out[evalcore.TargetingKeyAttribute] = boxed

	return out, true
}

// getFrom returns the JSON form of the parts of a context, which must be the same at every call, converted in one pass
// without the map of the queries; it is false when only a real round trip can read the values.
func (m *jsonDataMemo) getFrom(custom map[string]any, key string, anonymous bool) (any, bool) {
	m.once.Do(func() { m.data, m.ok = asJSONAttributes(custom, key, anonymous) })

	return m.data, m.ok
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
