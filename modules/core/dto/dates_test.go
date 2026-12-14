package dto_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/testhelpers/zonetest"
)

const (
	instantZulu   = "2026-01-02T03:04:05Z"
	instantOffset = "2026-01-02T01:04:05Z"
	instantDay    = "2026-01-02T00:00:00Z"
	literalQuoted = `"2026-01-02T03:04:05"`
	errGarbage    = `not a date: "garbage"`
	errNotADate   = "not a date"
)

// flagWithDate is a flag file with one scheduled step whose date is written as literal, in the given format.
func flagWithDate(format, literal string) string {
	switch format {
	case formatYAML:
		return "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: " +
			literal + "\n      defaultRule: {variation: b}\n"
	case formatJSON:
		return `{"f":{"variations":{"a":1,"b":2},"defaultRule":{"variation":"a"},"scheduledRollout":` +
			`[{"date":` + literal + `,"defaultRule":{"variation":"b"}}]}}`
	default:
		return "[f]\n[f.variations]\na=1\nb=2\n[f.defaultRule]\nvariation=\"a\"\n[[f.scheduledRollout]]\ndate = " +
			literal + "\n[f.scheduledRollout.defaultRule]\nvariation=\"b\"\n"
	}
}

// TestConvertToFlagStruct_Dates is every written form of a date in each format: a date without a zone is UTC, one
// with a zone is that instant, and what is no date is an error that names the flag, the field and the text. It runs in
// processes of several local time zones: the instant never depends on the zone of the machine.
func TestConvertToFlagStruct_Dates(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		tests := []struct {
			name    string
			format  string
			literal string
			want    string // the instant, RFC 3339 in UTC
			wantErr string // text the error holds
		}{
			{name: "yaml zulu", format: formatYAML, literal: instantZulu, want: instantZulu},
			{name: "yaml offset", format: formatYAML, literal: "2026-01-02T03:04:05+02:00", want: instantOffset},
			{name: "yaml no zone", format: formatYAML, literal: "2026-01-02T03:04:05", want: instantZulu},
			{
				name:    "yaml no zone fraction",
				format:  formatYAML,
				literal: "2026-01-02T03:04:05.5",
				want:    "2026-01-02T03:04:05.5Z",
			},
			{name: "yaml space", format: formatYAML, literal: "2026-01-02 03:04:05", want: instantZulu},
			{name: "yaml date", format: formatYAML, literal: "2026-01-02", want: instantDay},
			{name: "yaml quoted no zone", format: formatYAML, literal: literalQuoted, want: instantZulu},
			{name: "yaml quoted date", format: formatYAML, literal: `'2026-01-02'`, want: instantDay},
			{
				name:    "yaml number",
				format:  formatYAML,
				literal: "1767323045",
				wantErr: "cannot read this value as a date",
			},
			{name: "yaml text", format: formatYAML, literal: "garbage", wantErr: errGarbage},
			{name: "json zulu", format: formatJSON, literal: `"2026-01-02T03:04:05Z"`, want: instantZulu},
			{name: "json offset", format: formatJSON, literal: `"2026-01-02T03:04:05+02:00"`, want: instantOffset},
			{name: "json no zone", format: formatJSON, literal: literalQuoted, want: instantZulu},
			{name: "json space", format: formatJSON, literal: `"2026-01-02 03:04:05"`, want: instantZulu},
			{name: "json date", format: formatJSON, literal: `"2026-01-02"`, want: instantDay},
			{
				name:    "json year 10000",
				format:  formatJSON,
				literal: `"9999-12-31T23:59:59-01:00"`,
				wantErr: errNotADate,
			},
			{name: "json number", format: formatJSON, literal: "1767323045", wantErr: errNotADate},
			{name: "json text", format: formatJSON, literal: `"garbage"`, wantErr: errGarbage},
			{name: "toml zulu", format: formatTOML, literal: instantZulu, want: instantZulu},
			{name: "toml offset", format: formatTOML, literal: "2026-01-02T03:04:05+02:00", want: instantOffset},
			{name: "toml no zone", format: formatTOML, literal: "2026-01-02T03:04:05", want: instantZulu},
			{name: "toml space", format: formatTOML, literal: "2026-01-02 03:04:05", want: instantZulu},
			{name: "toml date", format: formatTOML, literal: "2026-01-02", want: instantDay},
			{name: "toml quoted no zone", format: formatTOML, literal: literalQuoted, want: instantZulu},
			{
				name:    "toml quoted offset",
				format:  formatTOML,
				literal: `"2026-01-02T03:04:05+02:00"`,
				want:    instantOffset,
			},
			{name: "toml number", format: formatTOML, literal: "1767323045", wantErr: "1767323045"},
			{name: "toml text", format: formatTOML, literal: `"garbage"`, wantErr: errGarbage},
			{name: "toml time of day", format: formatTOML, literal: "12:00:30", want: "0000-01-01T12:00:30Z"},
			{name: "toml no seconds", format: formatTOML, literal: "2026-01-02T03:04", want: "2026-01-02T03:04:00Z"},
			{
				name:    "toml no seconds space",
				format:  formatTOML,
				literal: "2026-01-02 03:04",
				want:    "2026-01-02T03:04:00Z",
			},
			{
				name:    "toml no seconds offset",
				format:  formatTOML,
				literal: "2026-01-02T03:04+02:00",
				want:    "2026-01-02T01:04:00Z",
			},
			{name: "toml time of day no seconds", format: formatTOML, literal: "12:30", want: "0000-01-01T12:30:00Z"},
			{name: "toml space offset", format: formatTOML, literal: "2026-01-02 03:04:05+02:00", want: instantOffset},
			{
				name:    "toml quoted time of day",
				format:  formatTOML,
				literal: `"12:00:30"`,
				wantErr: `not a date: "12:00:30"`,
			},
			{name: "toml quoted no seconds", format: formatTOML, literal: `"2026-01-02T03:04"`, wantErr: errNotADate},
			{name: "toml inline table", format: formatTOML, literal: "{a = 1}", wantErr: errNotADate},
			{
				name:    "yaml space offset",
				format:  formatYAML,
				literal: `"2026-01-02 03:04:05+02:00"`,
				wantErr: errNotADate,
			},
			{name: "json space offset", format: formatJSON, literal: `"2026-01-02 03:04:05Z"`, wantErr: errNotADate},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				flags, err := dto.ConvertToFlagStruct([]byte(flagWithDate(tt.format, tt.literal)), tt.format)
				if tt.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), tt.wantErr)

					return
				}

				require.NoError(t, err)

				got := (*flags["f"].Scheduled)[0].Date
				require.NotNil(t, got)
				assert.Equal(t, tt.want, got.Time.Format(time.RFC3339Nano))
				assert.Equal(t, time.UTC, got.Location())
			})
		}
	})
}

// A TOML date that is no date inside an inline table: the file is refused with the text, though no line names the flag.
func TestConvertToFlagStruct_TOMLInlineDate(t *testing.T) {
	t.Parallel()

	_, err := dto.ConvertToFlagStruct(
		[]byte("f = {variations = {a = 1}, scheduledRollout = [{date = \"yesterday\"}]}\n"), formatTOML,
	)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `not a date: "yesterday"`)
}

const flagF = `flag "f"`

// TestConvertToFlagStruct_TOMLDateFlag is the flag that a TOML date failure names: the one that holds the text, and
// none when two flags write the same text.
func TestConvertToFlagStruct_TOMLDateFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "an inline table of the flag",
			body: "f = {variations = {a = 1}, scheduledRollout = [{date = \"yesterday\"}]}\n",
			want: flagF,
		},
		{
			name: "a table of the flag",
			body: "[f]\nversion = \"1\"\n[[f.scheduledRollout]]\ndate = \"yesterday\"\n",
			want: flagF,
		},
		{
			name: "the same text in two flags names none",
			body: "[a]\nversion = \"yesterday\"\n[[b.scheduledRollout]]\ndate = \"yesterday\"\n",
			want: `not a date: "yesterday"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dto.ConvertToFlagStruct([]byte(tt.body), formatTOML)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)

			if tt.name == "the same text in two flags names none" {
				assert.NotContains(t, err.Error(), `flag "`)
			}
		})
	}
}
