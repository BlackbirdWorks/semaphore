package exporter_test

import (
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
		{name: "feature value string over", event: featureWith(func(e *exporter.FeatureEvent) { e.Value = long })},
		{name: "feature value string within", want: true,
			event: featureWith(func(e *exporter.FeatureEvent) { e.Value = "v" })},
		{name: "usage event", want: true, event: new(exporter.UsageEvent)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, exporter.WithinBounds(tt.event))
		})
	}
}
