package exporter_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
)

// TestWithinBounds: the fields of the built-in events are checked against their bounds, by length, with no encoding.
func TestWithinBounds(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", exporter.MaxEventStringBytes+1)

	tests := []struct {
		event exporter.ExportableEvent
		name  string
		want  bool
	}{
		{name: "tracking event within the bounds", want: true, event: &exporter.TrackingEvent{
			Kind: "tracking", Key: "k", UserKey: "u",
			EvaluationContext: map[string]any{"a": "b"}, TrackingDetails: map[string]any{"c": 1.5},
		}},
		{name: "tracking user key over", event: &exporter.TrackingEvent{
			Kind: "tracking", UserKey: strings.Repeat("u", exporter.MaxUserKeyBytes+1),
		}},
		{name: "tracking details string over", event: &exporter.TrackingEvent{
			Kind: "tracking", TrackingDetails: map[string]any{"c": long},
		}},
		{name: "tracking evaluation context list over", event: &exporter.TrackingEvent{
			Kind: "tracking", EvaluationContext: map[string]any{"c": make([]any, exporter.MaxEventMapKeys+1)},
		}},
		{name: "feature key over", event: &exporter.FeatureEvent{Kind: "feature", Key: long}},
		{name: "feature value string over", event: &exporter.FeatureEvent{Kind: "feature", Value: long}},
		{name: "feature value string within", want: true, event: &exporter.FeatureEvent{Kind: "feature", Value: "v"}},
		{name: "usage event", want: true, event: &exporter.UsageEvent{Kind: exporter.UsageKind, Key: "k"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, exporter.WithinBounds(tt.event))
		})
	}
}
