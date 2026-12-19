package exporter_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
)

// featureWith returns a feature event that the mutation changed.
func featureWith(mutate func(*exporter.FeatureEvent)) *exporter.FeatureEvent {
	event := new(exporter.FeatureEvent)
	mutate(event)

	return event
}

// trackingWith returns a tracking event that the mutation changed.
func trackingWith(mutate func(*exporter.TrackingEvent)) *exporter.TrackingEvent {
	event := new(exporter.TrackingEvent)
	mutate(event)

	return event
}

// TestWithinBounds: the fields of the built-in events are checked against their bounds, by length, with no encoding.
func TestWithinBounds(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", exporter.MaxEventStringBytes+1)

	tests := []struct {
		event exporter.ExportableEvent
		name  string
		want  bool
	}{
		{name: "tracking event within the bounds", want: true, event: trackingWith(func(e *exporter.TrackingEvent) {
			e.Key, e.UserKey = "k", "u"
			e.EvaluationContext = map[string]any{"a": "b"}
			e.TrackingDetails = map[string]any{"c": 1.5}
		})},
		{name: "tracking user key over", event: trackingWith(func(e *exporter.TrackingEvent) {
			e.UserKey = strings.Repeat("u", exporter.MaxUserKeyBytes+1)
		})},
		{name: "tracking details string over", event: trackingWith(func(e *exporter.TrackingEvent) {
			e.TrackingDetails = map[string]any{"c": long}
		})},
		{name: "tracking evaluation context list over", event: trackingWith(func(e *exporter.TrackingEvent) {
			e.EvaluationContext = map[string]any{"c": make([]any, exporter.MaxEventMapKeys+1)}
		})},
		{name: "feature key over", event: featureWith(func(e *exporter.FeatureEvent) { e.Key = long })},
		// the value, the variation, the version and the source come from the flag file of the operator: the byte budget
		// of the queue counts them, the bound of the event does not apply
		{name: "feature value string long", want: true,
			event: featureWith(func(e *exporter.FeatureEvent) { e.Value = strings.Repeat("x", 100000) })},
		{name: "feature value nested five levels", want: true, event: featureWith(func(e *exporter.FeatureEvent) {
			e.Value = map[string]any{"a": map[string]any{"b": []any{map[string]any{"c": []any{long}}}}}
		})},
		{name: "feature value of 200 keys", want: true, event: featureWith(func(feat *exporter.FeatureEvent) {
			value := make(map[string]any, 200)
			for i := range 200 {
				value[strconv.Itoa(i)] = "v"
			}

			feat.Value = value
		})},
		{
			name:  "feature variation long",
			want:  true,
			event: featureWith(func(e *exporter.FeatureEvent) { e.Variation = long }),
		},
		{
			name:  "feature version long",
			want:  true,
			event: featureWith(func(e *exporter.FeatureEvent) { e.Version = long }),
		},
		{
			name:  "feature source long",
			want:  true,
			event: featureWith(func(e *exporter.FeatureEvent) { e.Source = long }),
		},
		{
			name:  "feature context kind over",
			event: featureWith(func(e *exporter.FeatureEvent) { e.ContextKind = long }),
		},
		{name: "feature value string within", want: true,
			event: featureWith(func(e *exporter.FeatureEvent) { e.Value = "v" })},
		{name: "usage event", want: true, event: new(exporter.UsageEvent)},
		{name: "feature kind over", event: featureWith(func(e *exporter.FeatureEvent) { e.Kind = long })},
		{name: "tracking kind over", event: trackingWith(func(e *exporter.TrackingEvent) { e.Kind = long })},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, exporter.WithinBounds(tt.event))
		})
	}
}

// TestWithinClientBounds: for an event every field of which a client chose (the data collector) the variation, the
// version, the source and the value are bounded as well.
func TestWithinClientBounds(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", exporter.MaxEventStringBytes+1)

	tests := []struct {
		event exporter.ExportableEvent
		name  string
		want  bool
	}{
		{name: "feature within", want: true, event: featureWith(func(e *exporter.FeatureEvent) {
			e.Variation, e.Version, e.Source, e.Value = "v", "1", "SERVER", map[string]any{"a": "b"}
		})},
		{name: "variation over", event: featureWith(func(e *exporter.FeatureEvent) { e.Variation = long })},
		{name: "version over", event: featureWith(func(e *exporter.FeatureEvent) { e.Version = long })},
		{name: "source over", event: featureWith(func(e *exporter.FeatureEvent) { e.Source = long })},
		{name: "value string over", event: featureWith(func(e *exporter.FeatureEvent) { e.Value = long })},
		{name: "value nested too deep", event: featureWith(func(feat *exporter.FeatureEvent) {
			value := any("d")
			for range exporter.MaxClientValueNesting + 1 {
				value = map[string]any{"a": value}
			}

			feat.Value = value
		})},
		{name: "value nested three levels", want: true, event: featureWith(func(e *exporter.FeatureEvent) {
			e.Value = map[string]any{"a": []any{map[string]any{"b": "c"}}}
		})},
		{name: "kind over", event: featureWith(func(e *exporter.FeatureEvent) { e.Kind = long })},
		{name: "tracking within", want: true, event: new(exporter.TrackingEvent)},
		{name: "tracking kind over", event: trackingWith(func(e *exporter.TrackingEvent) { e.Kind = long })},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, exporter.WithinClientBounds(tt.event))
		})
	}
}
