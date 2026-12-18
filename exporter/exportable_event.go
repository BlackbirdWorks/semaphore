package exporter

import (
	"text/template"
	"time"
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

// formattedDate is a creation date (Unix seconds) as RFC 3339 in UTC, the value of {{ .FormattedDate}} in a CSV template.
func formattedDate(seconds int64) string {
	return time.Unix(seconds, 0).UTC().Format(time.RFC3339)
}

// featureEventCSV, trackingEventCSV and usageEventCSV are what a CSV template of an event runs on: the fields and
// methods of the event, and FormattedDate, which is made only when the template names it.
type (
	featureEventCSV  struct{ *FeatureEvent }
	trackingEventCSV struct{ *TrackingEvent }
	usageEventCSV    struct{ *UsageEvent }
)

// FormattedDate is the creation date as RFC 3339 in UTC.
func (e featureEventCSV) FormattedDate() string { return formattedDate(e.CreationDate) }

// FormattedDate is the creation date as RFC 3339 in UTC.
func (e trackingEventCSV) FormattedDate() string { return formattedDate(e.CreationDate) }

// FormattedDate is the creation date as RFC 3339 in UTC.
func (e usageEventCSV) FormattedDate() string { return formattedDate(e.CreationDate) }
