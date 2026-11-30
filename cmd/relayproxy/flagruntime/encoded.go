package flagruntime

import (
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	// maxEncodedVariation is the largest variation value that is encoded when its flag is loaded; a larger value is
	// encoded by each request, as before.
	maxEncodedVariation = 64 << 10
	// maxEncodedObject is what the encodings of one flags object may hold together (the size of an object is limited
	// to 16 MiB, and an encoding is of the same order): once it is reached the other values of the object are encoded
	// by the requests. A generation holds the encodings of every flags object it lists once.
	maxEncodedObject = 16 << 20
)

// encodings are the encoded variation values of the flags of an object or a flag set: by flag key, then by variation
// name. Only the values that cost something to encode have one: objects and arrays. A scalar is cheaper to encode than
// to look up, and a flag that has scheduled steps evaluates a copy of its variations, so it has none. The tables are
// built once, never written to afterwards and shared by every flag set and every generation that holds the flag.
type encodings map[string]map[string]flagstate.EncodedValue

// bytes is the number of bytes the encodings hold.
func (e encodings) bytes() int {
	total := 0

	for _, variations := range e {
		for _, encoded := range variations {
			total += encoded.Len()
		}
	}

	return total
}

// encodeFlag encodes the variation values of a flag that a request would encode. budget is what the object may still
// hold; the bytes kept are taken off it. count is raised by the number of values that were encoded (kept or not).
func encodeFlag(flag *flagdef.InternalFlag, budget, count *int) map[string]flagstate.EncodedValue {
	// the value of a flag with scheduled steps is a copy made for the evaluation, and the steps change variations
	if flag.Scheduled != nil || flag.Variations == nil {
		return nil
	}

	// most flags hold scalars only: they are found before the names are collected and sorted
	if !holdsContainer(*flag.Variations) {
		return nil
	}

	var out map[string]flagstate.EncodedValue

	for _, name := range slices.Sorted(maps.Keys(*flag.Variations)) {
		value := (*flag.Variations)[name]
		if value == nil || !isContainer(*value) {
			continue
		}

		*count++

		encoded, err := flagstate.EncodeValue(*value)
		if err != nil || encoded.Len() > maxEncodedVariation || encoded.Len() > *budget {
			continue
		}

		if out == nil {
			out = make(map[string]flagstate.EncodedValue, len(*flag.Variations))
		}

		out[name] = encoded
		*budget -= encoded.Len()
	}

	return out
}

// holdsContainer tells whether a variation of a flag is an object or an array.
func holdsContainer(variations map[string]*any) bool {
	for _, value := range variations {
		if value != nil && isContainer(*value) {
			return true
		}
	}

	return false
}

// isContainer tells whether a value is an object or an array, the two kinds of value of a flag that are encoded
// through reflection and, for an object, with its keys sorted.
func isContainer(value any) bool {
	switch value.(type) {
	case map[string]any, []any:
		return true
	default:
		return false
	}
}

// encodeFlags encodes the flags of an object that have no encoding yet, in key order so that the budget is spent the
// same way by every build. carried holds the encodings of the flags that keep the ones of the running table: they
// count against the budget of the object and are part of the result. It returns the encodings and the number of
// values that were encoded.
func encodeFlags(flags map[string]*flagdef.InternalFlag, keys []string, carried encodings) (encodings, int) {
	budget := max(maxEncodedObject-carried.bytes(), 0)
	count := 0
	out := carried

	for _, key := range slices.Sorted(slices.Values(keys)) {
		if encoded := encodeFlag(flags[key], &budget, &count); encoded != nil {
			if out == nil {
				out = encodings{}
			}

			out[key] = encoded
		}
	}

	return out, count
}

// EncodedValue returns the encoding of a variation value of a flag, made when the flag was loaded, or the zero value
// when there is none: the value is a scalar, is large, its flag has scheduled steps, or the flag set holds no such
// variation. The result is shared and read only.
func (f *FlagSet) EncodedValue(flagKey, variation string) flagstate.EncodedValue {
	if f == nil {
		return flagstate.EncodedValue{}
	}

	return f.enc[flagKey][variation]
}

// EncodedBytes is the number of bytes the encodings of the flag set hold: what it adds to the memory of a generation
// (the encodings of a flags object are shared by every flag set and generation that lists the object).
func (f *FlagSet) EncodedBytes() int {
	return f.enc.bytes()
}
