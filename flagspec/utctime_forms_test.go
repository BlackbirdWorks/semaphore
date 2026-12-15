package flagspec_test

import (
	"encoding/json/v2"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// TestParseUTC_extremeDates: the edges of the years that the text forms write, and what is not a date. A date is
// read as written or refused: no year wraps, no zone of the machine is read, no space is trimmed.
func TestParseUTC_extremeDates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "year zero", text: utcFirstYear, want: utcFirstYear},
		{name: "year 9999", text: "9999-12-31T23:59:59.999999999Z", want: "9999-12-31T23:59:59.999999999Z"},
		{name: "zone-less is UTC", text: "9999-12-31T23:59:59", want: "9999-12-31T23:59:59Z"},
		{name: "offset moves to UTC", text: "2030-01-01T00:00:00+05:30", want: "2029-12-31T18:30:00Z"},
		{name: "date only", text: "0001-01-01", want: "0001-01-01T00:00:00Z"},
		{name: "past 9999 by offset", text: "9999-12-31T23:59:59-01:00", want: ""},
		{name: "before year zero by offset", text: "0000-01-01T00:00:00+01:00", want: ""},
		{name: "five digit year", text: "10000-01-01T00:00:00Z", want: ""},
		{name: "the year of the largest time", text: "292277026596-12-04T15:30:07Z", want: ""},
		{name: "negative year", text: "-0001-01-01T00:00:00Z", want: ""},
		{name: "leading space", text: " 2030-01-01", want: ""},
		{name: "trailing space", text: "2030-01-01 ", want: ""},
		{name: "unicode digits", text: "٢٠٣٠-٠١-٠١", want: ""},
		{name: "month 13", text: "2030-13-01", want: ""},
		{name: "leap second", text: "2030-01-01T23:59:60Z", want: ""},
		{name: "number", text: "1767323045", want: ""},
		{name: "blank", text: "", want: ""},
		{name: "control byte", text: "2030-01-01\x00", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := flagspec.ParseUTC(tt.text)
			if tt.want == "" {
				require.ErrorIs(t, err, flagspec.ErrNotADate)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Format(time.RFC3339Nano))
			assert.Equal(t, time.UTC, got.Location())
		})
	}
}

// formRead is what one reader of a date makes of a text.
type formRead struct {
	err  error
	when flagspec.UTCTime
}

// plainText tells whether a TOML basic string holds text as it is: printable ASCII with no quote and no backslash.
func plainText(text string) bool {
	return !strings.ContainsFunc(text, func(r rune) bool {
		return r == '"' || r == '\\' || !unicode.IsPrint(r) || r > unicode.MaxASCII
	})
}

// readForms reads text as a JSON string, a YAML string, a TOML string and, for a text that needs no escape, a bare
// YAML scalar (the timestamp of the library).
func readForms(t *testing.T, text string) map[string]formRead {
	t.Helper()

	out := map[string]formRead{}

	var read formRead

	read.err = read.when.UnmarshalYAML(&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: text})
	out["YAML"] = read

	quoted, err := json.Marshal(text, jsonkit.Wire())
	require.NoError(t, err)

	read = formRead{}
	read.err = read.when.UnmarshalJSON(quoted)
	out["JSON"] = read

	if !plainText(text) {
		return out
	}

	read = formRead{}
	read.err = read.when.UnmarshalTOML([]byte(strconv.Quote(text)))
	out["TOML"] = read

	// a bare scalar is the YAML timestamp of the library when the plain parser reads the text: the same instant
	if strings.TrimSpace(text) == text && text != "" {
		var bare struct {
			When flagspec.UTCTime `yaml:"when"`
		}

		read = formRead{err: yaml.Unmarshal([]byte("when: "+text), &bare), when: bare.When}
		out["bare YAML"] = read
	}

	return out
}

// dateShape is the documented forms of a date, written apart from the parser: a day, or a day and a time (with a
// space or more, or a T; the hour has one digit or two, as the layouts of the library read it) with
// optional fractional seconds, and a zone (Z or an offset) only behind a T.
var dateShape = regexp.MustCompile(
	`^\d{4}-\d{2}-\d{2}$|^\d{4}-\d{2}-\d{2}(T| +)\d{1,2}:\d{2}:\d{2}([.,]\d+)?$|` +
		`^\d{4}-\d{2}-\d{2}T\d{1,2}:\d{2}:\d{2}([.,]\d+)?(Z|[+-]\d{2}:\d{2})$`,
)

// FuzzDateForms: the same text is the same instant, or the same refusal, in a JSON string, a YAML string, a quoted TOML
// string and the plain parser: no format reads a date that another one refuses. A date is in UTC, in the years 0 to
// 9999.
func FuzzDateForms(f *testing.F) {
	for _, seed := range []string{
		utcZulu, utcOffset, utcNoZone, utcDay, "2030-01-01T12:00:00Z", utcFirstYear, "9999-12-31T23:59:59Z",
		"9999-12-31T23:59:59-01:00", "292277026596-12-04T15:30:07Z", " 2030-01-01", "2030-01-01 ", "", "x",
		"2030-01-01T12:00:00z", "2030-01-01t12:00:00Z", "0000-01-01 0:00:00", "0000-10-01T0:00:00+00:00",
		"2030-01-01T12:00:00,5Z", "2030-01-01T12:00:00.1234567890Z", "2030-01-01  12:00:00",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, text string) {
		if !utf8.ValidString(text) {
			t.Skip("a JSON string cannot carry invalid UTF-8") // the other readers are fuzzed with it in FuzzParse
		}

		want, wantErr := flagspec.ParseUTC(text)

		for form, read := range readForms(t, text) {
			if form == "bare YAML" && wantErr != nil {
				continue // the YAML library reads forms of its own, which are in range
			}

			assert.Equal(t, wantErr == nil, read.err == nil, "%s: %q", form, text)

			if wantErr == nil && read.err == nil {
				assert.True(t, want.Equal(read.when.Time), "%s: %q", form, text)
			}
		}

		if wantErr == nil {
			assert.Regexp(t, dateShape, text, "a text outside the documented forms was read as a date")
			assert.Equal(t, time.UTC, want.Location())
			assert.GreaterOrEqual(t, want.Year(), 0)
			assert.LessOrEqual(t, want.Year(), 9999)
		}
	})
}
