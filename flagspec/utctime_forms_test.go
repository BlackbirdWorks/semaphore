package flagspec_test

import (
	"encoding/json/v2"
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
		{name: "year zero", text: "0000-01-01T00:00:00Z", want: "0000-01-01T00:00:00Z"},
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
		{name: "empty", text: "", want: ""},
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

// FuzzDateForms: the same text is the same instant, or the same refusal, in a JSON string, a YAML string, a quoted TOML
// string and the plain parser: no format reads a date that another one refuses.
func FuzzDateForms(f *testing.F) {
	for _, seed := range []string{
		utcZulu, utcOffset, utcNoZone, utcDay, "2026-01-02 03:04:05", "2026-01-02T03:04:05.123456789-05:30",
		"2030-01-01T12:00:00Z", "0000-01-01T00:00:00Z", "9999-12-31T23:59:59Z", "9999-12-31T23:59:59-01:00",
		"292277026596-12-04T15:30:07Z", " 2030-01-01", "2030-01-01 ", "", "x", "2030-01-01T12:00:00z", "2030-01-01t12:00:00Z",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, text string) {
		if !utf8.ValidString(text) {
			t.Skip("a JSON string cannot carry invalid UTF-8") // other readers are fuzzed with it in FuzzParse
		}

		// a TOML basic string needs no escape for these; the other texts are for the plain parser alone
		plain := true

		for _, r := range text {
			if r == '"' || r == '\\' || !unicode.IsPrint(r) || r > unicode.MaxASCII {
				plain = false
			}
		}

		want, wantErr := flagspec.ParseUTC(text)

		var fromYAML, fromJSON, fromTOML flagspec.UTCTime

		errYAML := fromYAML.UnmarshalYAML(&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: text})
		quoted, err := json.Marshal(text)
		require.NoError(t, err)

		errJSON := fromJSON.UnmarshalJSON(quoted)

		assert.Equal(t, wantErr == nil, errYAML == nil, "YAML: %q", text)
		assert.Equal(t, wantErr == nil, errJSON == nil, "JSON: %q", text)

		if plain {
			errTOML := fromTOML.UnmarshalTOML([]byte(strconv.Quote(text)))
			assert.Equal(t, wantErr == nil, errTOML == nil, "TOML: %q", text)
		}

		if wantErr != nil {
			return
		}

		assert.True(t, want.Equal(fromYAML.Time), "YAML: %q", text)
		assert.True(t, want.Equal(fromJSON.Time), "JSON: %q", text)

		if plain {
			assert.True(t, want.Equal(fromTOML.Time), "TOML: %q", text)
		}

		// the same text written without quotes is the YAML timestamp of the library, the same instant
		var bare struct {
			When flagspec.UTCTime `yaml:"when"`
		}

		if plain && strings.TrimSpace(text) == text && text != "" {
			require.NoError(t, yaml.Unmarshal([]byte("when: "+text), &bare), "bare YAML: %q", text)
			assert.True(t, want.Equal(bare.When.Time), "bare YAML: %q", text)
		}

		assert.Equal(t, time.UTC, want.Location())
		assert.GreaterOrEqual(t, want.Year(), 0)
		assert.LessOrEqual(t, want.Year(), 9999)
	})
}
