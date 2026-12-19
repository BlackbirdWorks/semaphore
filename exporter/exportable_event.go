package exporter

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"text/template"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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

// WriteJSONLines writes the events to out, one line of JSON each: the bytes are the ones of
// [ExportableEvent.FormatInJSON] for each event, one after the other. When every event is of a built-in type (a type
// switch on the concrete types: an event type that embeds one of them and overrides FormatInJSON is not matched), one
// encoder writes them all and no event makes a buffer of its own. A batch with any other event is written from the
// FormatInJSON of each.
func WriteJSONLines(out io.Writer, events []ExportableEvent) error {
	if !allBuiltIn(events) {
		for _, event := range events {
			line, err := event.FormatInJSON()
			if err != nil {
				return fmt.Errorf("format event JSON: %w", err)
			}

			_, err = out.Write(line)
			if err != nil {
				return fmt.Errorf("write event JSON: %w", err)
			}
		}

		return nil
	}

	// One buffer of the call holds one event at a time and its bytes reach out only once the event is complete: an
	// event that fails midway leaves no partial line in out.
	var (
		buf bytes.Buffer
		enc = jsontext.NewEncoder(&buf, jsonkit.Wire())
	)

	for _, event := range events {
		buf.Reset()

		err := jsonv2.MarshalEncode(enc, event)
		if err != nil {
			return fmt.Errorf("marshal event JSON: %w", err)
		}

		_, err = out.Write(buf.Bytes())
		if err != nil {
			return fmt.Errorf("write event JSON: %w", err)
		}
	}

	return nil
}

func allBuiltIn(events []ExportableEvent) bool {
	for _, event := range events {
		switch event.(type) {
		case *FeatureEvent, *UsageEvent, *TrackingEvent:
		default:
			return false
		}
	}

	return true
}
