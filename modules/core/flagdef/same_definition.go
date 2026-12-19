package flagdef

import (
	"maps"
	"reflect"
	"slices"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// SameDefinition reports whether the two flags say the same: every field of the flag, of its rules and of its scheduled
// steps that a configuration sets is deeply equal. The data that validating a flag derives from its queries
// (Rule.Resolved) is left out: it belongs to the Service that validated the flag, and follows
// from Rule.Query. Two flags that were not validated by the same Service say the same when their definitions are
// equal.
//
// The order of the rules and of the scheduled steps is part of the definition (the first rule that matches wins, the
// steps apply in order). A pointer to a nil list and a pointer to an empty list are the same (reflect.DeepEqual
// tells them apart): both have no rules, and a list is read by its length.
func (f *InternalFlag) SameDefinition(other *InternalFlag) bool {
	return f.compareDefinition(other, true)
}

// SameForClients reports whether the two flags are the same as a client sees them: [InternalFlag.SameDefinition]
// without the settings of the relay that no client reads (the span attributes). The flag configuration, the hash of
// a flag and the ETag are made of what clients see.
func (f *InternalFlag) SameForClients(other *InternalFlag) bool {
	return f.compareDefinition(other, false)
}

func (f *InternalFlag) compareDefinition(other *InternalFlag, withRelaySettings bool) bool {
	if f == other {
		return true
	}

	if f == nil || other == nil {
		return false
	}

	return sameVariations(f.Variations, other.Variations) &&
		sameRules(f.Rules, other.Rules) &&
		ptrEqual(f.BucketingKey, other.BucketingKey) &&
		sameRule(f.DefaultRule, other.DefaultRule) &&
		sameExperimentation(f.Experimentation, other.Experimentation) &&
		sameScheduled(f.Scheduled, other.Scheduled) &&
		f.sameSettings(other) &&
		(!withRelaySettings || sameSpanAttributes(f.SpanAttributes, other.SpanAttributes))
}

// sameSettings compares the plain settings of the flag.
func (f *InternalFlag) sameSettings(other *InternalFlag) bool {
	return ptrEqual(f.TrackEvents, other.TrackEvents) &&
		ptrEqual(f.Disable, other.Disable) &&
		ptrEqual(f.Version, other.Version) &&
		sameMetadata(f.Metadata, other.Metadata)
}

// Equal is [InternalFlag.SameDefinition]. It is what cmp.Equal (the comparison of the flags before and after a reload)
// calls, so that the data derived from the definition (the shared metadata of the answers, the compiled queries) is
// left out and every field of the definition is compared.
func (f *InternalFlag) Equal(other *InternalFlag) bool {
	return f.SameDefinition(other)
}

func sameRules(left, right *[]Rule) bool {
	if left == nil || right == nil {
		return left == right
	}

	if len(*left) != len(*right) {
		return false
	}

	for i := range *left {
		if !sameRule(&(*left)[i], &(*right)[i]) {
			return false
		}
	}

	return true
}

// sameRule compares the fields of the rules but Resolved.
func sameRule(left, right *Rule) bool {
	if left == nil || right == nil {
		return left == right
	}

	return ptrEqual(left.Name, right.Name) &&
		ptrEqual(left.Query, right.Query) &&
		ptrEqual(left.VariationResult, right.VariationResult) &&
		ptrEqualBy(left.Percentages, right.Percentages, sameFloatMaps) &&
		sameProgressive(left.ProgressiveRollout, right.ProgressiveRollout) &&
		ptrEqual(left.Disable, right.Disable) &&
		ptrEqual(left.OnError, right.OnError)
}

func sameScheduled(left, right *[]ScheduledStep) bool {
	if left == nil || right == nil {
		return left == right
	}

	if len(*left) != len(*right) {
		return false
	}

	for i := range *left {
		one, other := &(*left)[i], &(*right)[i]
		if !sameDate(one.Date, other.Date) || !one.InternalFlag.SameDefinition(&other.InternalFlag) {
			return false
		}
	}

	return true
}

// ptrEqual compares like [reflect.DeepEqual]: the same pointer is equal, a nil pointer is only equal to a nil pointer,
// else the values are compared with ==, so that a NaN is not equal to itself behind two different pointers.
func ptrEqual[T comparable](left, right *T) bool {
	if left == right {
		return true
	}

	if left == nil || right == nil {
		return false
	}

	return *left == *right
}

// sameFloatMaps compares like [reflect.DeepEqual], which tells a nil map from an empty one and takes the very same
// map for equal even when it holds a NaN. The typed comparison answers when it finds the maps equal; when it does not,
// [reflect.DeepEqual] has the last word, which only matters for the same map behind two pointers.
func sameFloatMaps(one, other map[string]float64) bool {
	if (one == nil) != (other == nil) {
		return false
	}

	return maps.Equal(one, other) || reflect.DeepEqual(one, other)
}

// ptrEqualBy is [ptrEqual] for a value that equal compares.
func ptrEqualBy[T any](left, right *T, equal func(T, T) bool) bool {
	if left == right {
		return true
	}

	if left == nil || right == nil {
		return false
	}

	return equal(*left, *right)
}

func sameProgressive(left, right *ProgressiveRollout) bool {
	if left == right {
		return true
	}

	if left == nil || right == nil {
		return false
	}

	return sameProgressiveStep(left.Initial, right.Initial) && sameProgressiveStep(left.End, right.End)
}

func sameProgressiveStep(left, right *ProgressiveRolloutStep) bool {
	if left == right {
		return true
	}

	if left == nil || right == nil {
		return false
	}

	return ptrEqual(left.Variation, right.Variation) && ptrEqual(left.Percentage, right.Percentage) &&
		sameDate(left.Date, right.Date)
}

// The comparisons below answer true from a typed comparison that allocates nothing, and leave every other answer to
// [reflect.DeepEqual]: the typed comparison only says "equal" when the values are, by the rules of DeepEqual, so the
// result is the one of DeepEqual, and an unchanged flag (the common case of a reload) costs no allocation.

// sameDate compares the instant and the location of a time as they are stored.
func sameDate(left, right *flagspec.UTCTime) bool {
	if left == right {
		return true
	}

	if left != nil && right != nil && *left == *right {
		return true
	}

	return reflect.DeepEqual(left, right)
}

func sameExperimentation(left, right *ExperimentationRollout) bool {
	if left == right {
		return true
	}

	if left != nil && right != nil && sameDate(left.Start, right.Start) && sameDate(left.End, right.End) {
		return true
	}

	return reflect.DeepEqual(left, right)
}

func sameSpanAttributes(left, right *spanattr.AttributeLists) bool {
	if left == right {
		return true
	}

	if left != nil && right != nil && sameStrings(left.RequestHeaders, right.RequestHeaders) &&
		sameStrings(left.FlagMetadata, right.FlagMetadata) {
		return true
	}

	return reflect.DeepEqual(left, right)
}

// sameStrings is true for two lists that hold the same strings and are both nil or both not nil.
func sameStrings(left, right []string) bool {
	return (left == nil) == (right == nil) && slices.Equal(left, right)
}

func sameVariations(left, right *map[string]*any) bool {
	return sameMapPtr(left, right, samePlainValue)
}

func sameMetadata(left, right *map[string]any) bool {
	return sameMapPtr(left, right, plainEqual)
}

// sameMapPtr is true for the same pointer and for two maps of equal length whose values the typed comparison finds
// equal one by one; a nil map and an empty map are told apart, as [reflect.DeepEqual] does. Any other answer is the
// one of DeepEqual.
func sameMapPtr[M ~map[string]V, V any](left, right *M, same func(V, V) bool) bool {
	if left == right {
		return true
	}

	if left != nil && right != nil && (*left == nil) == (*right == nil) && len(*left) == len(*right) {
		equal := true

		for key, one := range *left {
			other, found := (*right)[key]
			if !found || !same(one, other) {
				equal = false

				break
			}
		}

		if equal {
			return true
		}
	}

	return reflect.DeepEqual(left, right)
}

// samePlainValue is true when both are the same pointer, or both are nil, or hold plain values that are equal.
func samePlainValue(left, right *any) bool {
	if left == right {
		return true
	}

	return left != nil && right != nil && plainEqual(*left, *right)
}

// plainEqual is true for two nil values and for two booleans, strings or numbers of one type that are equal. A
// NaN is not equal to itself, as for [reflect.DeepEqual]. Any other pair (a list, a map, two types) is false, and
// the caller asks DeepEqual.
func plainEqual(left, right any) bool {
	switch one := left.(type) {
	case nil:
		return right == nil
	case bool:
		other, ok := right.(bool)

		return ok && one == other
	case string:
		other, ok := right.(string)

		return ok && one == other
	case float64:
		other, ok := right.(float64)

		return ok && one == other
	case int:
		other, ok := right.(int)

		return ok && one == other
	case int64:
		other, ok := right.(int64)

		return ok && one == other
	default:
		return false
	}
}
