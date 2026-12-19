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

// TextFormatter is implemented by the events that render a template with the raw values and no CSV rule: the log
// exporter prints a free text line, not a CSV row.
type TextFormatter interface {
	FormatInText(textTemplate *template.Template) ([]byte, error)
}

// FormatInText renders the event with the template as free text: through [TextFormatter] when the event has it, else
// as [ExportableEvent.FormatInCSV] does.
func FormatInText(event ExportableEvent, textTemplate *template.Template) ([]byte, error) {
	if formatter, ok := event.(TextFormatter); ok {
		text, err := formatter.FormatInText(textTemplate)
		if err != nil {
			return nil, fmt.Errorf("format event text: %w", err)
		}

		return text, nil
	}

	text, err := event.FormatInCSV(textTemplate)
	if err != nil {
		return nil, fmt.Errorf("format event text: %w", err)
	}

	return text, nil
}
