package events_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
)

const (
	featureOnlyField = "{{ .Variation}}"
	noSuchField      = "{{ .NoSuchField}}"
	brokenTemplate   = "{{ .Value"
	csvSetting       = "csvTemplate"
	logSetting       = "logFormat"
)

// TestBuilder_TemplatesOfTheEventType checks that a template that does not parse, or that reads a field the events of
// the exporter do not have, is rejected when the exporter is built, with an error that names the entry and the setting.
func TestBuilder_TemplatesOfTheEventType(t *testing.T) {
	t.Parallel()

	csv := func(kind string) func(eventType, text string) bootstrap.Exporter {
		return func(eventType, text string) bootstrap.Exporter {
			return bootstrap.Exporter{Kind: kind, EventType: eventType, CsvTemplate: text}
		}
	}

	templated := []struct {
		with    func(eventType, text string) bootstrap.Exporter
		kind    string
		setting string
	}{
		{csv(bootstrap.ExporterFile), kindFile, csvSetting},
		{csv(bootstrap.ExporterS3), bootstrap.ExporterS3, csvSetting},
		{csv(bootstrap.ExporterGoogleStorage), bootstrap.ExporterGoogleStorage, csvSetting},
		{csv(bootstrap.ExporterAzure), bootstrap.ExporterAzure, csvSetting},
		{func(eventType, text string) bootstrap.Exporter {
			return bootstrap.Exporter{Kind: bootstrap.ExporterLog, EventType: eventType, LogFormat: text}
		}, bootstrap.ExporterLog, logSetting},
	}

	cases := []struct {
		name      string
		eventType string
		text      string
	}{
		{
			name:      "a tracking exporter reading a feature field",
			eventType: events.EventTypeTracking,
			text:      featureOnlyField,
		},
		{
			name:      "a feature exporter reading a field no event has",
			eventType: events.EventTypeFeature,
			text:      noSuchField,
		},
		{
			name:      "a tracking exporter reading a field no event has",
			eventType: events.EventTypeTracking,
			text:      noSuchField,
		},
		{name: "a template that does not parse", eventType: "", text: brokenTemplate},
	}

	for _, kind := range templated {
		for _, tt := range cases {
			t.Run(kind.kind+", "+tt.name, func(t *testing.T) {
				t.Parallel()

				specs := events.Specs{Exporters: map[string]bootstrap.Exporter{"bad": kind.with(tt.eventType, tt.text)}}

				built, err := events.Builder{}.Exporters(context.Background(), specs)
				require.ErrorIs(t, err, events.ErrInvalidSettings)
				assert.Nil(t, built)
				assert.Contains(t, err.Error(), `exporters[0] "bad"`)
				assert.Contains(t, err.Error(), kind.setting)
			})
		}
	}
}

// TestBuilder_TemplatesAreCheckedStatically pins the rule of the check: the template is parsed and its references to
// the event are resolved against the type of the event, never executed. A reference is checked where the dot is the
// event (the main template, the condition of an if, the pipeline and the else branch of if, with and range, and after
// $); the body of a with or a range has another dot, and what cannot be resolved is accepted.
func TestBuilder_TemplatesAreCheckedStatically(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		eventType string
		text      string
		wantErr   bool
	}{
		{
			name:      "valid on real data, fails on an empty event",
			eventType: events.EventTypeFeature,
			text:      "{{ slice .UserKey 1 }}",
		},
		{name: "the same for a tracking event", eventType: events.EventTypeTracking, text: "{{ slice .UserKey 1 }}"},
		{name: "a map index", eventType: events.EventTypeTracking, text: `{{ index .TrackingDetails "value" }}`},
		{name: "a method of the event", eventType: events.EventTypeFeature, text: "{{ .GetKey}};{{ .FormattedDate}}"},
		{
			name:      "a field of the event after $",
			eventType: events.EventTypeFeature,
			text:      "{{ with .Metadata }}{{ $.Key }}{{ end }}",
		},
		{
			name: "a valid field in each branch", eventType: events.EventTypeFeature,
			text: "{{ if .Default }}{{ .Variation }}{{ else }}{{ .Value }}{{ end }}",
		},
		{
			name: "an unknown field in a branch the empty event does not take", eventType: events.EventTypeFeature,
			text: "{{ if .UserKey }}{{ .NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in an else branch", eventType: events.EventTypeFeature,
			text: "{{ if .Default }}{{ .Key }}{{ else }}{{ .NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in the condition of an if", eventType: events.EventTypeTracking,
			text: "{{ if .Value }}x{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in the pipeline of a with", eventType: events.EventTypeFeature,
			text: "{{ with .NoSuchField }}x{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in the else branch of a with", eventType: events.EventTypeFeature,
			text: "{{ with .Metadata }}x{{ else }}{{ .NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field after the root variable inside a with", eventType: events.EventTypeFeature,
			text: "{{ with .Metadata }}{{ $.NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name:      "a field after with is the field of the value of the pipeline: not checked",
			eventType: events.EventTypeFeature, text: "{{ with .Metadata }}{{ .AnythingAtAll }}{{ end }}",
		},
		{
			name:      "a field after range is the field of the element: not checked",
			eventType: events.EventTypeFeature, text: "{{ range .Metadata }}{{ .AnythingAtAll }}{{ end }}",
		},
		{
			name:      "a variable is not resolved",
			eventType: events.EventTypeFeature,
			text:      "{{ $x := .Key }}{{ $x.Anything }}",
		},
		{name: "a template that does not parse", eventType: events.EventTypeFeature, text: "{{ .Key", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			specs := events.Specs{Exporters: map[string]bootstrap.Exporter{"a": {
				Kind: bootstrap.ExporterFile, OutputDir: t.TempDir(), EventType: tt.eventType, CsvTemplate: tt.text,
			}}}

			built, err := events.Builder{}.Exporters(context.Background(), specs)
			if tt.wantErr {
				require.ErrorIs(t, err, events.ErrInvalidSettings)
				assert.Contains(t, err.Error(), `exporters[0] "a"`)
				assert.Contains(t, err.Error(), "csvTemplate")

				return
			}

			require.NoError(t, err)
			assert.Len(t, built, 1)
		})
	}
}
