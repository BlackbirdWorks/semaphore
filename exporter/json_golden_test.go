package exporter_test

import (
	"embed"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var goldenFS embed.FS

// The JSON of the exported events is a wire format (queues, files, webhooks): its bytes are pinned, nil and empty
// maps, HTML characters, big numbers and nulls included.
func TestEvents_FormatInJSON_Golden(t *testing.T) {
	t.Parallel()

	feature := func(value any, meta map[string]any) *exporter.FeatureEvent {
		return &exporter.FeatureEvent{
			Kind: kindFeature, UserKey: "u<1>&", CreationDate: 1617970547, Key: "k ", Variation: "v", Value: value,
			Metadata:    meta,
			ContextKind: "",
			Default:     false,
			Version:     "",
			Source:      "",
		}
	}

	tests := []struct {
		format func() ([]byte, error)
		name   string
	}{
		{name: "feature_nil_meta", format: feature("s", nil).FormatInJSON},
		{name: "feature_empty_meta", format: feature("<b>&", map[string]any{}).FormatInJSON},
		{name: "feature_nil_value", format: feature(nil, map[string]any{"z": 1, "a": []string{}}).FormatInJSON},
		{
			name: "feature_numbers",
			format: feature(
				map[string]any{"b": 1.0, "a": 12345678901234567890.0, "c": int64(1) << 60, "d": 1e21},
				nil,
			).FormatInJSON,
		},
		{
			name:   "feature_nested",
			format: feature(map[string]any{"n": []any{nil, map[string]any{}, "é"}}, nil).FormatInJSON,
		},
		{
			name: "tracking_nil_maps",
			format: (&exporter.TrackingEvent{
				Kind: "tracking", UserKey: "u", CreationDate: 2, Key: "k",
				ContextKind:       "",
				EvaluationContext: nil,
				TrackingDetails:   nil,
			}).FormatInJSON,
		},
		{
			name: "tracking_values",
			format: (&exporter.TrackingEvent{
				Kind: kindTracking, ContextKind: contextKindUser, UserKey: "u", CreationDate: 2, Key: "<k>",
				EvaluationContext: map[string]any{"z": "&", "a": nil, "m": map[string]any{"y": 1, "x": 2}},
				TrackingDetails:   exporter.TrackingEventDetails{"b": []int{}, "a": 1.5},
			}).FormatInJSON,
		},
	}

	var all strings.Builder

	for _, tt := range tests {
		got, err := tt.format()
		require.NoError(t, err)

		_, _ = all.WriteString("== " + tt.name + "\n")
		_, _ = all.Write(got)
	}

	fixture.Assert(t, goldenFS, "json_golden/events.txt", all.String())
}
