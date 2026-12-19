package exporter

import (
	"fmt"
	"text/template"
)

// ExportableEvent is an event that can be sent to the exporters.
type ExportableEvent interface {
	// GetUserKey returns the unique key for the event.
	GetUserKey() string
	// GetKey returns the unique key for the event.
	GetKey() string
	// GetCreationDate returns the creationDate of the event.
	GetCreationDate() int64
	// FormatInCSV FormatEventInCSV returns the event in CSV format.
	FormatInCSV(csvTemplate *template.Template) ([]byte, error)
	// FormatInJSON FormatEventInJSON returns the event in JSON format.
	FormatInJSON() ([]byte, error)
}

// FormatInText renders the event with the template as free text, with the raw values and no CSV rule, for the built-in
// event types only (a type switch on the concrete types: an event type that embeds one of them and overrides
// [ExportableEvent.FormatInCSV], to redact a field for instance, is not matched and keeps its own formatting). Any
// other event is rendered by its FormatInCSV.
func FormatInText(event ExportableEvent, textTemplate *template.Template) ([]byte, error) {
	var (
		text []byte
		err  error
	)

	switch typed := event.(type) {
	case *FeatureEvent:
		text, err = typed.FormatInText(textTemplate)
	case *UsageEvent:
		text, err = typed.FormatInText(textTemplate)
	case *TrackingEvent:
		text, err = typed.FormatInText(textTemplate)
	default:
		text, err = event.FormatInCSV(textTemplate)
	}

	if err != nil {
		return nil, fmt.Errorf("format event text: %w", err)
	}

	return text, nil
}
