package exporter

import (
	"math"
	"reflect"
)

// eventOverhead is what an event counts for besides its strings: the names of its fields, its numbers and its
// punctuation, as the JSON form has them.
const eventOverhead = 128

// entryOverhead is what a value of a map or a list counts for besides its strings.
const entryOverhead = 16

// EventSize is the size of an event for the byte limit of an exporter and for the byte budget of its queue: an
// approximation that is cheap (the length of the strings of the event, plus a constant for the rest), so the store can
// ask for it for each event it takes. It is not a bound of the encoded event and not a lower bound either: nothing is
// encoded, so the JSON escaping of a string and the memory overhead of a map are not counted. The value of a feature
// event is walked to any depth (it is operator data, see [WithinBounds]; a map or list that holds itself counts as a
// constant where it comes back); the metadata and the details of the
// events are bounded. A value of a Go type the relay does not build (a typed slice or map from the Go API) counts as
// a constant. An event of another type than the built-in ones is measured by its JSON form. A nil event counts for
// the constant.
func EventSize(event ExportableEvent) int {
	switch typed := event.(type) {
	case *FeatureEvent:
		if typed == nil {
			return eventOverhead
		}

		return eventOverhead + len(typed.Kind) + len(typed.UserKey) + len(typed.Key) + len(typed.ContextKind) +
			len(typed.Variation) + len(typed.Version) + len(typed.Source) + nestedSize(typed.Value, math.MaxInt) +
			mapSize(typed.Metadata)
	case *TrackingEvent:
		if typed == nil {
			return eventOverhead
		}

		return eventOverhead + len(typed.Kind) + len(typed.UserKey) + len(typed.Key) + len(typed.ContextKind) +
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

// cycleCheckLevel is the nesting from which the walk of a value remembers the maps and lists it is inside of: a value
// of the relay (decoded JSON) is a tree and never reaches it, a value of the Go API can hold itself.
const cycleCheckLevel = 8

// nestedSize is the size of a value, to depth levels of maps and lists. A map or a list that holds itself counts as a
// constant where it comes back.
func nestedSize(value any, depth int) int {
	var walk walker

	return walk.size(value, depth, 0)
}

type walker struct {
	// inside holds the maps and lists the walk is in; it is made only past cycleCheckLevel.
	inside map[uintptr]struct{}
	// cut is set when the walk met a map or a list below its depth limit and did not read it.
	cut bool
}

func (w *walker) size(value any, depth, level int) int {
	switch typed := value.(type) {
	case string:
		return len(typed)
	case map[string]any:
		return w.mapWalk(typed, depth, level)
	case []any:
		return w.sliceWalk(typed, depth, level)
	default:
		return entryOverhead
	}
}

func (w *walker) mapWalk(typed map[string]any, depth, level int) int {
	if depth <= 0 {
		w.cut = true

		return entryOverhead
	}

	var addr uintptr
	if level >= cycleCheckLevel {
		addr = reflect.ValueOf(typed).Pointer()
		if w.enter(addr) {
			return entryOverhead
		}
	}

	size := 0

	for key, item := range typed {
		size += entryOverhead + len(key) + w.size(item, depth-1, level+1)
	}

	if level >= cycleCheckLevel {
		delete(w.inside, addr)
	}

	return size
}

func (w *walker) sliceWalk(typed []any, depth, level int) int {
	if depth <= 0 {
		w.cut = true

		return entryOverhead
	}

	var addr uintptr

	checking := level >= cycleCheckLevel && len(typed) > 0
	if checking {
		addr = reflect.ValueOf(typed).Pointer()
		if w.enter(addr) {
			return entryOverhead
		}
	}

	size := 0

	for _, item := range typed {
		size += entryOverhead + w.size(item, depth-1, level+1)
	}

	if checking {
		delete(w.inside, addr)
	}

	return size
}

// enter notes that the walk goes into the map or list at that address, and reports whether it is inside of it already.
func (w *walker) enter(address uintptr) bool {
	if w.inside == nil {
		w.inside = make(map[uintptr]struct{})
	}

	if _, again := w.inside[address]; again {
		return true
	}

	w.inside[address] = struct{}{}

	return false
}
