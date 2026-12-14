package flagspec

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

// DateForms is what a reader says when a date is not read.
const DateForms = "expected a date: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, " +
	"or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01"

// ErrNotADate is the class of the error of a text that is not a date.
var ErrNotADate = errors.New("not a date")

// UTCTime is the one type for a date or date-time that a flag file, a flag set file or a document carries (the date of a
// scheduled step, of a progressive rollout, the window of an experimentation). A time written without a zone is UTC, on
// every server, in YAML, JSON and TOML alike; a time with a zone is that instant; the machine zone is never read.
//
// It is a [time.Time] that is always in UTC and is read from text as UTC when the text has no zone. The zero value
// is the zero time.
type UTCTime struct{ time.Time }

// UTCOf is t in UTC.
func UTCOf(t time.Time) UTCTime { return UTCTime{t.UTC()} }

// UTCPtr is a pointer to t in UTC.
func UTCPtr(t time.Time) *UTCTime {
	value := UTCOf(t)

	return &value
}

// ParseUTC reads text in one of the forms of [DateForms]. The result is in UTC. The error shows the text: it is
// configuration, never user data.
func ParseUTC(text string) (UTCTime, error) {
	// the forms, in the order they are tried: a form without a zone is UTC, and the fractional seconds are optional
	for _, layout := range [...]string{
		time.RFC3339Nano,                      // 2026-01-02T03:04:05Z, 2026-01-02T03:04:05.5+02:00
		"2006-01-02T15:04:05.999999999",       // 2026-01-02T03:04:05
		"2006-01-02 15:04:05.999999999Z07:00", // 2026-01-02 03:04:05Z
		"2006-01-02 15:04:05.999999999",       // 2026-01-02 03:04:05
		"2006-01-02",                          // 2026-01-02, midnight
	} {
		parsed, err := time.Parse(layout, text)
		if err == nil {
			return UTCTime{parsed.UTC()}, nil
		}
	}

	return UTCTime{}, fmt.Errorf("%w: %q: %s", ErrNotADate, text, DateForms)
}

// UnmarshalText implements [encoding.TextUnmarshaler] (a JSON or TOML string).
func (t *UTCTime) UnmarshalText(text []byte) error {
	parsed, err := ParseUTC(string(text))
	if err != nil {
		return err
	}

	*t = parsed

	return nil
}

// UnmarshalJSON implements [json.Unmarshaler]: only a string is a date (a number is not an epoch time).
func (t *UTCTime) UnmarshalJSON(data []byte) error {
	token, err := jsontext.NewDecoder(bytes.NewReader(data)).ReadToken()
	if err != nil || token.Kind() != '"' {
		return fmt.Errorf("%w: %s: %s", ErrNotADate, data, DateForms)
	}

	return t.UnmarshalText([]byte(token.String()))
}

// MarshalYAML implements [yaml.Marshaler]: a timestamp in UTC, RFC 3339 with a "Z". (The JSON and text forms are
// those of the [time.Time] it holds, which is in UTC.)
func (t *UTCTime) MarshalYAML() (any, error) {
	node := &yaml.Node{}

	err := node.Encode(t.UTC())
	if err != nil {
		return nil, fmt.Errorf("encoding a date: %w", err)
	}

	return node, nil
}

// UnmarshalYAML implements [yaml.Unmarshaler]: a scalar, quoted or not, in one of the forms of [DateForms]. A scalar that
// the YAML library resolved as a number, a boolean or null is not a date.
func (t *UTCTime) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || (node.Tag != "!!str" && node.Tag != "!!timestamp") {
		return &yaml.TypeError{Errors: []string{
			fmt.Sprintf("line %d: %s: cannot read this value as a date: %s", node.Line, ErrNotADate, DateForms),
		}}
	}

	if node.Tag == "!!timestamp" {
		// what the YAML library reads as a timestamp (2030-1-1t12:00:00z, a date, a date and time with no zone: UTC)
		var when time.Time

		err := node.Decode(&when)
		if err != nil {
			return &yaml.TypeError{Errors: []string{fmt.Sprintf("line %d: %s", node.Line, err)}}
		}

		*t = UTCOf(when)

		return nil
	}

	parsed, err := ParseUTC(node.Value)
	if err != nil {
		return &yaml.TypeError{Errors: []string{fmt.Sprintf("line %d: %s", node.Line, err)}}
	}

	*t = parsed

	return nil
}

// DatePattern is the pattern of the text of a date, for a JSON schema: a date, or a date and time with a "T" or a space
// between them, with fractional seconds and a zone that are both optional.
const DatePattern = `^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})?)?$`

// TOMLDateError is the error of a TOML value that is not a date: Raw is the value as the file writes it, so that the
// reader can find the flag that holds it.
type TOMLDateError struct {
	Err error
	Raw string
}

// Error is the text of the error: it shows the text that is not a date.
func (e *TOMLDateError) Error() string { return e.Err.Error() }

// Unwrap gives [ErrNotADate].
func (e *TOMLDateError) Unwrap() error { return e.Err }

// unquoteTOML is the text of a TOML basic string ("...") or literal string ('...') written on one line.
func unquoteTOML(raw string) (string, error) {
	if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' {
		return raw[1 : len(raw)-1], nil
	}

	text, err := strconv.Unquote(raw)
	if err != nil {
		return "", fmt.Errorf("unquote: %w", err)
	}

	return text, nil
}

// parseTOML is [ParseUTC], and a TOML time of day (12:00:00) too: it is UTC on 0000-01-01.
func parseTOML(text string) (UTCTime, error) {
	when, err := time.Parse("15:04:05.999999999", text)
	if err == nil {
		return UTCTime{when.UTC()}, nil
	}

	return ParseUTC(text)
}

// UnmarshalTOML implements the unmarshaler interface of go-toml (the reader must enable it): raw is the value as the
// file writes it, a TOML date, a date-time with or without an offset, a time of day or a string. A date or a date-time
// without an offset is UTC. Another kind of value (a number) is not a date.
func (t *UTCTime) UnmarshalTOML(raw []byte) error {
	text := string(raw)

	if len(raw) > 0 && (raw[0] == '"' || raw[0] == '\'') {
		unquoted, err := unquoteTOML(text)
		if err != nil {
			return &TOMLDateError{Err: fmt.Errorf("%w: %s: %s", ErrNotADate, text, DateForms), Raw: text}
		}

		text = unquoted
	}

	parsed, err := parseTOML(text)
	if err != nil {
		return &TOMLDateError{Err: err, Raw: string(raw)}
	}

	*t = parsed

	return nil
}
