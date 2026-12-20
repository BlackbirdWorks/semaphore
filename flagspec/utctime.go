package flagspec

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// DateForms is what a reader says when a date is not read.
const DateForms = "expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, " +
	"or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01"

// maxYear is the last year that the text forms of a date write.
const maxYear = 9999

// DatePattern is the pattern of the text of a date, for a JSON schema: a date, or a date and time with a "T" or a space
// between them (one or more spaces), with fractional seconds (a point or a comma) and a zone that are both optional.
const DatePattern = `^\d{4}-\d{2}-\d{2}((T| +)\d{2}:\d{2}:\d{2}([.,]\d+)?(Z|[+-]\d{2}:\d{2})?)?$`

// ErrNotADate is the class of the error of a text that is not a date.
var ErrNotADate = errors.New("not a date")

// UTCTime is the one type for a date or date-time that a flag file or a flag set file carries (the date of a scheduled
// step or of a progressive rollout, the window of an experimentation). A time written without a zone is UTC, on every
// server, in YAML, JSON and TOML alike; a time with a zone is that instant; the machine zone is never read.
//
// It is a [time.Time] that is always in UTC and is read from text as UTC when the text has no zone. The zero value
// is the zero time.
type UTCTime struct{ time.Time }

// TOMLDateError is the error of a TOML value that is not a date: Raw is the value as the file writes it, so that the
// reader can find the flag that holds it.
type TOMLDateError struct {
	Err error
	Raw string
}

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
		time.RFC3339Nano,                // 2026-01-02T03:04:05Z, 2026-01-02T03:04:05.5+02:00
		"2006-01-02T15:04:05.999999999", // 2026-01-02T03:04:05
		"2006-01-02 15:04:05.999999999", // 2026-01-02 03:04:05
		"2006-01-02",                    // 2026-01-02, midnight
	} {
		parsed, err := time.Parse(layout, text)
		if err == nil && inRange(parsed.UTC()) {
			return UTCTime{parsed.UTC()}, nil
		}
	}

	return UTCTime{}, fmt.Errorf("%w: %q: %s", ErrNotADate, text, DateForms)
}

// inRange tells that when, in UTC, has a year that the text forms can write (0000 to 9999): a date at the edge with an
// offset moves out of it, and could not be written back.
func inRange(when time.Time) bool {
	year := when.Year()

	return year >= 0 && year <= maxYear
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
	// the options of the other readers of this package (and of jsonkit.Lenient, which this package cannot import)
	dec := jsontext.NewDecoder(
		bytes.NewReader(data),
		jsontext.AllowDuplicateNames(true),
		jsontext.AllowInvalidUTF8(true),
	)

	token, err := dec.ReadToken()
	if err != nil || token.Kind() != '"' {
		return fmt.Errorf("%w: %s: %s", ErrNotADate, data, DateForms)
	}

	// the token is voided by the next read: take its text first
	text := token.String()

	// a date is one string: a second value after it is no part of the date
	_, err = dec.ReadToken()
	if !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: %s: %s", ErrNotADate, data, DateForms)
	}

	return t.UnmarshalText([]byte(text))
}

// UnmarshalYAML implements [yaml.Unmarshaler]: a scalar, quoted or not, in one of the forms of [DateForms]. A scalar
// that the YAML library resolved as a number, a boolean or null is not a date.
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

		if !inRange(when.UTC()) {
			return &yaml.TypeError{Errors: []string{
				fmt.Sprintf("line %d: %s: %s", node.Line, ErrNotADate, DateForms),
			}}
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

// Error is the text of the error: it shows the text that is not a date.
func (e *TOMLDateError) Error() string { return e.Err.Error() }

// Unwrap gives [ErrNotADate].
func (e *TOMLDateError) Unwrap() error { return e.Err }

// unquoteTOML is the text of a TOML string: basic ("..."), literal ('...') or either one written with three quotes.
func unquoteTOML(raw string) (string, error) {
	for _, quote := range [...]string{`"""`, `'''`} {
		if len(raw) >= 2*len(quote) && strings.HasPrefix(raw, quote) && strings.HasSuffix(raw, quote) {
			inner := strings.TrimPrefix(strings.TrimPrefix(raw[len(quote):len(raw)-len(quote)], "\r"), "\n")
			if quote[0] == '\'' {
				return inner, nil
			}

			return unquoteBasic(inner)
		}
	}

	if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' {
		return raw[1 : len(raw)-1], nil
	}

	return unquoteBasic(strings.TrimSuffix(strings.TrimPrefix(raw, `"`), `"`))
}

// unquoteBasic is the text of the inside of a TOML basic string.
func unquoteBasic(inner string) (string, error) {
	text, err := strconv.Unquote(`"` + inner + `"`)
	if err != nil {
		return "", fmt.Errorf("unquote: %w", err)
	}

	return text, nil
}

// bareTOML is the text of a TOML date-time that is not a string, with the upper case that RFC 3339 and the forms of
// [DateForms] have: TOML allows a "t" and a "z".
func bareTOML(text string) string {
	const separator = 10 // the length of the date, 2006-01-02

	if len(text) > separator && text[separator] == 't' {
		text = text[:separator] + "T" + text[separator+1:]
	}

	if before, found := strings.CutSuffix(text, "z"); found {
		return before + "Z"
	}

	return text
}

// parseTOML is [ParseUTC] for a TOML value that is not a string, and the forms that only a TOML value has: a time of
// day (12:00:00 is UTC on 0000-01-01), a space between the date and the time of a date-time with an offset, and a
// time of day without seconds (2030-01-01T12:00, 12:00; TOML 1.1).
func parseTOML(text string) (UTCTime, error) {
	for _, layout := range [...]string{
		"15:04:05.999999999",                  // 12:00:00
		"15:04",                               // 12:00
		"2006-01-02 15:04:05.999999999Z07:00", // 2026-01-02 03:04:05Z
		"2006-01-02T15:04Z07:00",              // 2026-01-02T03:04Z
		"2006-01-02T15:04",                    // 2026-01-02T03:04
		"2006-01-02 15:04Z07:00",              // 2026-01-02 03:04+02:00
		"2006-01-02 15:04",                    // 2026-01-02 03:04
	} {
		when, err := time.Parse(layout, text)
		if err == nil && inRange(when.UTC()) {
			return UTCTime{when.UTC()}, nil
		}
	}

	return ParseUTC(text)
}

// UnmarshalTOML implements the unmarshaler interface of go-toml (the reader must enable it): raw is the value as the
// file writes it, a TOML date, a date-time with or without an offset, a time of day or a string. A date or a date-time
// without an offset is UTC. Another kind of value (a number) is not a date.
func (t *UTCTime) UnmarshalTOML(raw []byte) error {
	text := string(raw)
	parse := parseTOML

	if len(raw) > 0 && (raw[0] == '"' || raw[0] == '\'') {
		unquoted, err := unquoteTOML(text)
		if err != nil {
			return &TOMLDateError{Err: fmt.Errorf("%w: %s: %s", ErrNotADate, text, DateForms), Raw: text}
		}

		// a string is read as in JSON and YAML: the TOML-only forms are for a value that is not a string
		text, parse = unquoted, ParseUTC
	} else {
		text = bareTOML(text)
	}

	parsed, err := parse(text)
	if err != nil {
		return &TOMLDateError{Err: err, Raw: string(raw)}
	}

	*t = parsed

	return nil
}
