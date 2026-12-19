package filebatch_test

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/filebatch"
)

const userContext = "user"

// redacted is an event type that embeds a built-in event and writes its own JSON.
type redacted struct {
	*exporter.FeatureEvent
}

func (redacted) FormatInJSON() ([]byte, error) { return []byte("{\"redacted\":true}\n"), nil }

// The JSON file of a batch holds, for each event, the bytes of its FormatInJSON, whatever the types of the events are:
// one encoder writes a batch of built-in events, and a batch with another type is written from FormatInJSON.
func TestWriter_WriteIn_JSONLinesAreTheFormatInJSONBytes(t *testing.T) {
	t.Parallel()

	feature := func(key string) *exporter.FeatureEvent {
		return &exporter.FeatureEvent{
			Kind: kindFeature, ContextKind: userContext, UserKey: "u-" + key, CreationDate: 1617970547, Key: key,
			Variation: "on", Value: "<&é\" >", Source: sourceServer, Default: false, Version: "",
			Metadata: map[string]any{"b": 1.5, "a": []any{"x", nil}},
		}
	}

	tests := []struct {
		name   string
		events []exporter.ExportableEvent
	}{
		{name: "no event"},
		{name: "feature events", events: []exporter.ExportableEvent{feature("a"), feature("b"), feature("c")}},
		{
			name: "every built-in type",
			events: []exporter.ExportableEvent{
				feature("a"),
				&exporter.UsageEvent{Kind: "usage", FlagSet: "default", Key: "k", Count: 3},
				&exporter.TrackingEvent{
					Kind: kindTracking, ContextKind: userContext, UserKey: "u", Key: "t", CreationDate: 1617970547,
					EvaluationContext: nil, TrackingDetails: nil,
				},
			},
		},
		{
			name:   "a built-in type that formats itself",
			events: []exporter.ExportableEvent{feature("a"), redacted{feature("b")}, feature("c")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var want strings.Builder

			for _, event := range tt.events {
				line, err := event.FormatInJSON()
				require.NoError(t, err)

				want.Write(line)
			}

			writer := &filebatch.Writer{Format: formatJSON, OutputDir: t.TempDir(), Filename: "batch"}
			path, err := writer.WriteIn(t.TempDir(), tt.events)
			require.NoError(t, err)

			got, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, want.String(), string(got))
		})
	}
}
