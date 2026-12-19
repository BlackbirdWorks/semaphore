package exporter

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"fmt"
	"text/template"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/csvfield"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// UsageKind is the kind of a [UsageEvent].
const UsageKind = "usage"

// usageTimeLayout is the layout of the instants of a usage record: RFC 3339 in UTC, to the millisecond.
const usageTimeLayout = "2006-01-02T15:04:05.000Z07:00"

// UsageEvent is the aggregated record of the use of one flag in one window: how many answers held the flag, and when
// the last one was served. It is not made per request: the relay counts the answers of every flag on a counter, and
// writes one record per used flag at the end of each window. Several relay replicas each write their own record: a
// sink adds the counts up and takes the largest lastUsed.
//
//nolint:lll,govet // struct tags (json, parquet) can not be wrapped; fieldalignment: field order is the column order of the CSV and Parquet exports and the key order of the JSON export
type UsageEvent struct {
	// Kind of a usage record is usage.
	Kind string `example:"usage" json:"kind" parquet:"name=kind, type=BYTE_ARRAY, convertedtype=UTF8"`

	// FlagSet is the name of the flag set the flag belongs to.
	FlagSet string `example:"default" json:"flagSet" parquet:"name=flagSet, type=BYTE_ARRAY, convertedtype=UTF8"`

	// Key of the flag that was used.
	Key string `example:"my-feature-flag" json:"key" parquet:"name=key, type=BYTE_ARRAY, convertedtype=UTF8"`

	// Count is the number of answers that held the flag in the window: single evaluations, bulk answers and
	// all-flags answers, answered with a body or with a 304.
	Count int64 `example:"42" json:"count" parquet:"name=count, type=INT64"`

	// LastUsed is the instant of the last answer that held the flag (RFC 3339, UTC).
	LastUsed string `example:"2026-12-09T10:00:42.017Z" json:"lastUsed" parquet:"name=lastUsed, type=BYTE_ARRAY, convertedtype=UTF8"`

	// WindowStart is the start of the window the count belongs to (RFC 3339, UTC).
	WindowStart string `example:"2026-12-09T10:00:00.000Z" json:"windowStart" parquet:"name=windowStart, type=BYTE_ARRAY, convertedtype=UTF8"`

	// WindowEnd is the end of the window (RFC 3339, UTC).
	WindowEnd string `example:"2026-12-09T10:01:00.000Z" json:"windowEnd" parquet:"name=windowEnd, type=BYTE_ARRAY, convertedtype=UTF8"`

	// CreationDate is the end of the window at Unix epoch time in seconds.
	CreationDate int64 `example:"1780999260" json:"creationDate" parquet:"name=creationDate, type=INT64"`
}

// UsageEventParams are the values of the record of the use of a flag.
type UsageEventParams struct {
	// LastUsed is the instant of the last answer that held the flag.
	LastUsed time.Time
	// WindowStart is the start of the window the count belongs to.
	WindowStart time.Time
	// WindowEnd is the end of the window.
	WindowEnd time.Time
	// FlagSet is the name of the flag set the flag belongs to.
	FlagSet string
	// Key is the key of the flag that was used.
	Key string
	// Count is the number of answers that held the flag in the window.
	Count int64
}

// NewUsageEvent returns the record of the use of a flag in the window [WindowStart, WindowEnd]. The instants are
// written in UTC, whatever zone they come in. The params must not be nil: a nil pointer panics.
func NewUsageEvent(params *UsageEventParams) *UsageEvent {
	return &UsageEvent{
		Kind:         UsageKind,
		FlagSet:      params.FlagSet,
		Key:          params.Key,
		Count:        params.Count,
		LastUsed:     params.LastUsed.UTC().Format(usageTimeLayout),
		WindowStart:  params.WindowStart.UTC().Format(usageTimeLayout),
		WindowEnd:    params.WindowEnd.UTC().Format(usageTimeLayout),
		CreationDate: params.WindowEnd.Unix(),
	}
}

// GetKey returns the key of the flag.
func (u *UsageEvent) GetKey() string { return u.Key }

// GetUserKey returns the name of the flag set: a usage record has no user, and the flag set is what a sink partitions
// the records by.
func (u *UsageEvent) GetUserKey() string { return u.FlagSet }

// GetCreationDate returns the end of the window, in seconds.
func (u *UsageEvent) GetCreationDate() int64 { return u.CreationDate }

// FormatInCSV returns the usage record formatted as a CSV line using csvTemplate. Every value the template prints
// is made safe as cell content, the text of the template is written as it is (see csv_cell.go).
func (u *UsageEvent) FormatInCSV(csvTemplate *template.Template) ([]byte, error) {
	if cellTemplate(csvTemplate) {
		return u.formatDefaultShape(csvTemplate)
	}

	out, err := renderCSV(csvTemplate, u.templateData())
	if err != nil {
		return nil, fmt.Errorf("format usage record CSV: %w", err)
	}

	return out, nil
}

// FormatInText returns the usage record rendered by the template with the raw values, as it is: no CSV rules apply.
// The log exporter uses it.
func (u *UsageEvent) FormatInText(textTemplate *template.Template) ([]byte, error) {
	var buf bytes.Buffer

	err := textTemplate.Execute(&buf, u.templateData())
	if err != nil {
		return nil, fmt.Errorf("format usage record: %w", err)
	}

	return buf.Bytes(), nil
}

// FormatInJSON returns the usage record formatted as JSON.
func (u *UsageEvent) FormatInJSON() ([]byte, error) {
	b, err := jsonv2.Marshal(u, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal usage event JSON: %w", err)
	}

	b = append(b, '\n')

	return b, nil
}

// formatDefaultShape renders a template of the shape of the default one (see cellTemplate): every field is its own
// safe cell. It is the fast form of the general path, with the same result.
func (u *UsageEvent) formatDefaultShape(csvTemplate *template.Template) ([]byte, error) {
	var buf bytes.Buffer

	formattedDate := time.Unix(u.GetCreationDate(), 0).UTC().Format(time.RFC3339)

	err := csvTemplate.Execute(&buf, struct {
		*UsageEvent

		Kind, FlagSet, Key, LastUsed, WindowStart, WindowEnd string
		FormattedDate                                        string
	}{
		UsageEvent:    u,
		Kind:          csvfield.Field(u.Kind),
		FlagSet:       csvfield.Field(u.FlagSet),
		Key:           csvfield.Field(u.Key),
		LastUsed:      csvfield.Field(u.LastUsed),
		WindowStart:   csvfield.Field(u.WindowStart),
		WindowEnd:     csvfield.Field(u.WindowEnd),
		FormattedDate: formattedDate,
	})
	if err != nil {
		return nil, fmt.Errorf("format usage record CSV: %w", err)
	}

	return buf.Bytes(), nil
}

// templateData is the data of the templates: the event and its FormattedDate.
func (u *UsageEvent) templateData() any {
	return struct {
		*UsageEvent

		FormattedDate string
	}{UsageEvent: u, FormattedDate: time.Unix(u.GetCreationDate(), 0).UTC().Format(time.RFC3339)}
}
