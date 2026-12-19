package exporter

// The bounds of the fields of an event. An evaluation event is built from what a client sends (the evaluation
// context, its exporter metadata, the events of the data collector), so each field a client controls has a size limit:
// an event over a limit is not queued (see [WithinBounds]). A cut field is not an option: a cut user key would
// attribute the usage to another user.
//
// The fields that come from the flag file of the operator are not bounded by [WithinBounds]: the value of the flag,
// its variation name, its version and its source. An evaluation event is never dropped for them (the evaluation was
// served, and the usage must be exported); the byte budget of the queue counts their size (see [EventSize]) and bounds
// what they hold. The data collector takes these same fields from the client, so there [WithinClientBounds] bounds
// them too.
const (
	// MaxUserKeyBytes is the largest user key of an event, in bytes.
	MaxUserKeyBytes = 1024
	// MaxEventStringBytes is the largest string of an event other than the user key, in bytes: the flag key, the
	// variation, the version, the source, and each string value of the metadata and of the tracking details.
	MaxEventStringBytes = 1024
	// MaxEventMapKeys is the largest number of entries of the metadata of an event, of its evaluation context and of
	// its tracking details (and of each map nested in them).
	MaxEventMapKeys = 64
	// MaxEventNesting is the deepest nesting of maps and lists in a value of an event: a value of a map is depth one,
	// a value of a map in a map is depth two. A deeper value is over the bound, it is not walked.
	MaxEventNesting = 2
	// MaxClientValueBytes is the largest total size of the value of a feature event that a client sends (see
	// [WithinClientBounds]), by the approximation of [EventSize]: 64 KiB, the order of the default body limit of the
	// evaluation routes. The value is a copy of the flag value of the operator, so it has no limit of entries, of
	// string length or of nesting of its own; the body limit of the collector and the byte budget of the queue are
	// the outer bounds.
	MaxClientValueBytes = 64 << 10
	// MaxClientValueDepth is the depth the walk of that value goes to: a value nested deeper is over the bound. It
	// protects the walk, it is not a limit of realistic values.
	MaxClientValueDepth = 64
)

// WithinBounds reports whether the fields of the event that a client controls are within the bounds above: the user
// key, the flag key, the kind, the context kind, the metadata of a feature event, and the key, the kind, the context
// kind, the evaluation context and the details of a tracking event. The value, variation, version and source of a
// feature event are operator data here and are not checked (see [WithinClientBounds]), except that the value of an
// event with Default set is the default value the client sent: it is held to [MaxClientValueBytes]. Every string of
// the checked fields (the user key against [MaxUserKeyBytes], the others against [MaxEventStringBytes]) is measured
// by its length, a map or a list has at most [MaxEventMapKeys] entries and nests at most [MaxEventNesting] levels. The
// cost is that of reading the fields: nothing is encoded and nothing is allocated. An event of another type is within
// the bounds.
func WithinBounds(event ExportableEvent) bool {
	switch typed := event.(type) {
	case *FeatureEvent:
		return typed == nil || featureWithin(typed)
	case *TrackingEvent:
		return typed == nil || trackingWithin(typed)
	default:
		return true
	}
}

// WithinClientBounds is [WithinBounds] for an event whose every field a client chose, as the events of the data
// collector are: it checks the variation, the version, the source and the value of a feature event as well (the
// strings against [MaxEventStringBytes], the value by its total size against [MaxClientValueBytes], with a depth of
// at most [MaxClientValueDepth]). The size is read with the walk of [EventSize], so the cost is linear in the value.
func WithinClientBounds(event ExportableEvent) bool {
	if !WithinBounds(event) {
		return false
	}

	feature, ok := event.(*FeatureEvent)
	if !ok || feature == nil {
		return true
	}

	return len(feature.Variation) <= MaxEventStringBytes && len(feature.Version) <= MaxEventStringBytes &&
		len(feature.Source) <= MaxEventStringBytes && clientValueWithin(feature.Value)
}

// clientValueWithin reports whether the value of a collector event is within [MaxClientValueBytes] and
// [MaxClientValueDepth].
func clientValueWithin(value any) bool {
	var walk walker

	size := walk.size(value, MaxClientValueDepth, 0)

	return !walk.cut && size <= MaxClientValueBytes
}

func featureWithin(event *FeatureEvent) bool {
	// the flag key can be a name the client chose (a flag that does not exist), so it is bounded; the value, the
	// variation, the version and the source are read from the flag file and are not
	if len(event.UserKey) > MaxUserKeyBytes || len(event.Key) > MaxEventStringBytes ||
		len(event.Kind) > MaxEventStringBytes || len(event.ContextKind) > MaxEventStringBytes {
		return false
	}

	// a failed evaluation answers with the default value of the request, which is client data
	if event.Default && !clientValueWithin(event.Value) {
		return false
	}

	return len(event.Metadata) == 0 || mapWithin(event.Metadata, MaxEventNesting)
}

func trackingWithin(event *TrackingEvent) bool {
	if len(event.UserKey) > MaxUserKeyBytes || len(event.Key) > MaxEventStringBytes ||
		len(event.Kind) > MaxEventStringBytes || len(event.ContextKind) > MaxEventStringBytes {
		return false
	}

	return (len(event.EvaluationContext) == 0 || mapWithin(event.EvaluationContext, MaxEventNesting)) &&
		(len(event.TrackingDetails) == 0 || mapWithin(event.TrackingDetails, MaxEventNesting))
}

// mapWithin checks the entries of a map: its size, the length of its keys and its values. depth is the nesting that is
// left.
func mapWithin(entries map[string]any, depth int) bool {
	if len(entries) > MaxEventMapKeys {
		return false
	}

	for key, value := range entries {
		if len(key) > MaxEventStringBytes || !valueWithin(value, depth) {
			return false
		}
	}

	return true
}

// valueWithin checks a value of an event. Only the kinds a JSON document holds are walked: a value of another kind has
// a constant size to the exporters (a number, a boolean, nil).
func valueWithin(value any, depth int) bool {
	switch typed := value.(type) {
	case string:
		return len(typed) <= MaxEventStringBytes
	case map[string]any:
		return depth > 0 && mapWithin(typed, depth-1)
	case []any:
		if depth <= 0 || len(typed) > MaxEventMapKeys {
			return false
		}

		for _, item := range typed {
			if !valueWithin(item, depth-1) {
				return false
			}
		}

		return true
	default:
		return true
	}
}
