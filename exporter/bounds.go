package exporter

// The bounds of the fields of an event. An evaluation event is built from what a client sends (the evaluation
// context, its exporter metadata, the events of the data collector), so each field it keeps has a size limit: an event
// over a limit is not queued (see [WithinBounds]). A cut field is not an option: a cut user key would attribute the
// usage to another user.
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
)

// WithinBounds reports whether the fields of the event are within the bounds above. Every string of the fields (the
// user key against [MaxUserKeyBytes], the others against [MaxEventStringBytes]) is measured by its length, a map or a
// list has at most [MaxEventMapKeys] entries and nests at most [MaxEventNesting] levels. The cost is that of reading
// the fields: nothing is encoded and nothing is allocated. An event of another type is within the bounds.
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

func featureWithin(event *FeatureEvent) bool {
	if len(event.UserKey) > MaxUserKeyBytes || len(event.Key) > MaxEventStringBytes ||
		len(event.ContextKind) > MaxEventStringBytes || len(event.Variation) > MaxEventStringBytes ||
		len(event.Version) > MaxEventStringBytes || len(event.Source) > MaxEventStringBytes {
		return false
	}

	return (event.Value == nil || valueWithin(event.Value, MaxEventNesting)) &&
		(len(event.Metadata) == 0 || mapWithin(event.Metadata, MaxEventNesting))
}

func trackingWithin(event *TrackingEvent) bool {
	if len(event.UserKey) > MaxUserKeyBytes || len(event.Key) > MaxEventStringBytes ||
		len(event.ContextKind) > MaxEventStringBytes {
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
