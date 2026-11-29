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
