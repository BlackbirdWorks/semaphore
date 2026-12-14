// Package utctime is the one type for a date or date-time that a flag file, a flag set file or a document carries
// (the date of a scheduled step, of a progressive rollout, the window of an experimentation, the times of a manifest).
//
// A time written without a zone is UTC, on every server, in YAML, JSON and TOML alike; a time with a zone is that
// instant. The value is always held in UTC and written as RFC 3339 with a "Z". The machine zone is never read.
package utctime

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

// Layouts are the written forms that [Parse] reads, in the order it tries them. A form without a zone is UTC. The
// fractional seconds are optional in each.
var layouts = [...]string{
	time.RFC3339Nano,                      // 2026-01-02T03:04:05Z, 2026-01-02T03:04:05.5+02:00
	"2006-01-02T15:04:05.999999999",       // 2026-01-02T03:04:05
	"2006-01-02 15:04:05.999999999Z07:00", // 2026-01-02 03:04:05Z
	"2006-01-02 15:04:05.999999999",       // 2026-01-02 03:04:05
	"2006-01-02",                          // 2026-01-02, midnight
}

// Forms is what a reader says when a date is not read.
const Forms = "expected a date: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, " +
	"or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01"

// ErrNotADate is the class of the error of a text that is not a date.
var ErrNotADate = errors.New("not a date")

// Time is a [time.Time] that is always in UTC and is read from text as UTC when the text has no zone. The zero value
// is the zero time.
type Time struct{ time.Time }

// Of is t in UTC.
func Of(t time.Time) Time { return Time{t.UTC()} }

// Ptr is a pointer to t in UTC.
func Ptr(t time.Time) *Time {
	value := Of(t)

	return &value
}

// Parse reads text in one of the forms of [Forms]. The result is in UTC. The error shows the text: it is
// configuration, never user data.
func Parse(text string) (Time, error) {
	for _, layout := range layouts {
		parsed, err := time.Parse(layout, text)
		if err == nil {
			return Time{parsed.UTC()}, nil
		}
	}

	return Time{}, fmt.Errorf("%w: %q: %s", ErrNotADate, text, Forms)
}

// UnmarshalText implements [encoding.TextUnmarshaler] (a JSON or TOML string).
func (t *Time) UnmarshalText(text []byte) error {
	parsed, err := Parse(string(text))
	if err != nil {
		return err
	}

	*t = parsed

	return nil
}

// MarshalText implements [encoding.TextMarshaler]: RFC 3339 with a "Z".
func (t Time) MarshalText() ([]byte, error) {
	return []byte(t.UTC().Format(time.RFC3339Nano)), nil
}

// MarshalJSON implements [json.Marshaler]: a string, RFC 3339 with a "Z".
func (t Time) MarshalJSON() ([]byte, error) {
	return []byte(`"` + t.UTC().Format(time.RFC3339Nano) + `"`), nil
}

// UnmarshalJSON implements [json.Unmarshaler]: only a string is a date (a number is not an epoch time).
func (t *Time) UnmarshalJSON(data []byte) error {
	token, err := jsontext.NewDecoder(bytes.NewReader(data)).ReadToken()
	if err != nil || token.Kind() != '"' {
		return fmt.Errorf("%w: %s: %s", ErrNotADate, data, Forms)
	}

	return t.UnmarshalText([]byte(token.String()))
}

// MarshalYAML implements [yaml.Marshaler]: a timestamp in UTC.
func (t Time) MarshalYAML() (any, error) { return t.UTC(), nil }

// UnmarshalYAML implements [yaml.Unmarshaler]: a scalar, quoted or not, in one of the forms of [Forms]. A scalar that
// the YAML library resolved as a number, a boolean or null is not a date.
func (t *Time) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || (node.Tag != "!!str" && node.Tag != "!!timestamp") {
		return &yaml.TypeError{Errors: []string{
			fmt.Sprintf("line %d: %s: cannot read this value as a date: %s", node.Line, ErrNotADate, Forms),
		}}
	}

	if node.Tag == "!!timestamp" {
		// what the YAML library reads as a timestamp (2030-1-1t12:00:00z, a date, a date and time with no zone: UTC)
		var when time.Time

		err := node.Decode(&when)
		if err != nil {
			return &yaml.TypeError{Errors: []string{fmt.Sprintf("line %d: %s", node.Line, err)}}
		}

		*t = Of(when)

		return nil
	}

	parsed, err := Parse(node.Value)
	if err != nil {
		return &yaml.TypeError{Errors: []string{fmt.Sprintf("line %d: %s", node.Line, err)}}
	}

	*t = parsed

	return nil
}

// Pattern is the pattern of the text of a date, for a JSON schema: a date, or a date and time with a "T" or a space
// between them, with fractional seconds and a zone that are both optional.
const Pattern = `^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})?)?$`

// TOMLError is the error of a TOML value that is not a date: Raw is the value as the file writes it, so that the reader
// can find the flag that holds it.
type TOMLError struct {
	Err error
	Raw string
}

func (e *TOMLError) Error() string { return e.Err.Error() }

func (e *TOMLError) Unwrap() error { return e.Err }

// unquoteTOML is the text of a TOML basic string ("...") or literal string ('...') written on one line.
func unquoteTOML(raw string) (string, error) {
	if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' {
		return raw[1 : len(raw)-1], nil
	}

	return strconv.Unquote(raw)
}

// parseTOML is [Parse], and a TOML time of day (12:00:00) too: it is UTC on 0000-01-01.
func parseTOML(text string) (Time, error) {
	if when, err := time.Parse("15:04:05.999999999", text); err == nil {
		return Time{when.UTC()}, nil
	}

	return Parse(text)
}

// UnmarshalTOML implements [unstable.Unmarshaler] (the reader must enable it): raw is a TOML date, a date-time with or
// without an offset, or a string. A date or a date-time without an offset is UTC. Another kind of value (a time of day,
// a number) is not a date.
func (t *Time) UnmarshalTOML(raw []byte) error {
	text := string(raw)

	if len(raw) > 0 && (raw[0] == '"' || raw[0] == '\'') {
		unquoted, err := unquoteTOML(text)
		if err != nil {
			return &TOMLError{Err: fmt.Errorf("%w: %s: %s", ErrNotADate, text, Forms), Raw: text}
		}

		text = unquoted
	}

	parsed, err := parseTOML(text)
	if err != nil {
		return &TOMLError{Err: err, Raw: string(raw)}
	}

	*t = parsed

	return nil
}
