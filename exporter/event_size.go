package exporter

import "math"

// eventOverhead is what an event counts for besides its strings: the names of its fields, its numbers and its
// punctuation, as the JSON form has them.
const eventOverhead = 128

// entryOverhead is what a value of a map or a list counts for besides its strings.
const entryOverhead = 16

// EventSize is the size of an event for the byte limit of an exporter and for the byte budget of its queue: an
// approximation that is cheap (the length of the strings of the event, plus a constant for the rest), so the store can
// ask for it for each event it takes. It is not a bound of the encoded event and not a lower bound either: nothing is
// encoded, so the JSON escaping of a string and the memory overhead of a map are not counted. The value of a feature
// event is walked to any depth (it is operator data, see [WithinBounds]); the metadata and the details of the
// events are bounded. A value of a Go type the relay does not build (a typed slice or map from the Go API) counts as
// a constant. An event of another type than the built-in ones is measured by its JSON form. A nil event counts for
// the constant.
func EventSize(event ExportableEvent) int {
	switch typed := event.(type) {
	case *FeatureEvent:
		if typed == nil {
			return eventOverhead
		}

		return eventOverhead + len(typed.UserKey) + len(typed.Key) + len(typed.ContextKind) + len(typed.Variation) +
			len(typed.Version) + len(typed.Source) + nestedSize(typed.Value, math.MaxInt) + mapSize(typed.Metadata)
	case *TrackingEvent:
		if typed == nil {
			return eventOverhead
		}

		return eventOverhead + len(typed.UserKey) + len(typed.Key) + len(typed.ContextKind) +
			mapSize(typed.EvaluationContext) + mapSize(typed.TrackingDetails)
	case *UsageEvent:
		if typed == nil {
			return eventOverhead
		}

		return eventOverhead + len(typed.Kind) + len(typed.FlagSet) + len(typed.Key) + len(typed.LastUsed) +
			len(typed.WindowStart) + len(typed.WindowEnd)
	default:
		raw, err := event.FormatInJSON()
		if err != nil {
			return 1
		}

		return len(raw)
	}
}

func mapSize(entries map[string]any) int {
	size := 0

	for key, value := range entries {
		size += entryOverhead + len(key) + valueSize(value)
	}

	return size
}

// valueSize is the size of a value of a bounded field of an event (the metadata, the context, the details). It
// walks the maps and lists the way [WithinBounds] does, to the same
// depth: a nested value deeper than that counts as a constant (such an event is dropped before it is queued).
func valueSize(value any) int {
	return nestedSize(value, MaxEventNesting)
}

func nestedSize(value any, depth int) int {
	switch typed := value.(type) {
	case string:
		return len(typed)
	case map[string]any:
		if depth <= 0 {
			return entryOverhead
		}

		size := 0

		for key, item := range typed {
			size += entryOverhead + len(key) + nestedSize(item, depth-1)
		}

		return size
	case []any:
		if depth <= 0 {
			return entryOverhead
		}

		size := 0

		for _, item := range typed {
			size += entryOverhead + nestedSize(item, depth-1)
		}

		return size
	default:
		return entryOverhead
	}
}
