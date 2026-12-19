package exporter_test

import (
	"bytes"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// kindTracking is the kind of a tracking event; contextKindUser the kind of a user context.
const (
	kindTracking    = "tracking"
	contextKindUser = "user"
)

// TestFormatInCSV_HostileFields checks that every kind of event neutralises a formula, quotes a delimiter and keeps
// a line break out of its cells.
func TestFormatInCSV_HostileFields(t *testing.T) {
	t.Parallel()

	const (
		wantCell = "\"'=HYPERLINK(\"\"x\"\";\"\"y\"\")"
	)

	const hostile = "=HYPERLINK(\"x\";\"y\")\nrow"

	tests := []struct {
		event exporter.ExportableEvent
		name  string
		tmpl  string
		want  string
	}{
		{
			name: "feature event",
			event: &exporter.FeatureEvent{
				Kind:         kindFeature,
				ContextKind:  contextKindUser,
				UserKey:      hostile,
				CreationDate: 1,
				Key:          "+k",
				Variation:    "@v",
				Value:        "-x",
				Source:       "relay",
				Version:      "v1",
				Default:      false,
				Metadata:     nil,
			},
			tmpl: "{{ .UserKey}}|{{ .Key}}|{{ .Variation}}|{{ .Value}}\n",
			want: wantCell,
		},
		{
			name: "tracking event",
			event: &exporter.TrackingEvent{
				Kind:              kindTracking,
				ContextKind:       contextKindUser,
				UserKey:           hostile,
				CreationDate:      1,
				Key:               "=k",
				EvaluationContext: nil,
				TrackingDetails:   nil,
			},
			tmpl: "{{ .UserKey}}|{{ .Key}}\n",
			want: wantCell,
		},
		{
			name: "usage event",
			event: exporter.NewUsageEvent(&exporter.UsageEventParams{
				FlagSet:     hostile,
				Key:         "=k",
				LastUsed:    time.Unix(1, 0),
				WindowStart: time.Unix(1, 0),
				WindowEnd:   time.Unix(1, 0),
			}),
			tmpl: "{{ .FlagSet}}|{{ .Key}}\n",
			want: wantCell,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			line, err := tt.event.FormatInCSV(template.Must(template.New("t").Parse(tt.tmpl)))
			require.NoError(t, err)

			assert.Contains(t, string(line), tt.want)
			assert.Equal(t, 1, countNewlines(line), "one line")
		})
	}
}

func countNewlines(b []byte) int {
	return bytes.Count(b, []byte("\n"))
}
