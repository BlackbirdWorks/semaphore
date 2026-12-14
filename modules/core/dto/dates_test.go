package dto_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/testhelpers/zonetest"
)

// flagWithDate is a flag file with one scheduled step whose date is written as literal, in the given format.
func flagWithDate(format, literal string) string {
	switch format {
	case "yaml":
		return "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: " +
			literal + "\n      defaultRule: {variation: b}\n"
	case "json":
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
	zonetest.Each(t, func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			format  string
			literal string
			want    string // the instant, RFC 3339 in UTC
			wantErr string // text the error holds
		}{
			{name: "yaml zulu", format: "yaml", literal: "2026-01-02T03:04:05Z", want: "2026-01-02T03:04:05Z"},
			{name: "yaml offset", format: "yaml", literal: "2026-01-02T03:04:05+02:00", want: "2026-01-02T01:04:05Z"},
			{name: "yaml no zone", format: "yaml", literal: "2026-01-02T03:04:05", want: "2026-01-02T03:04:05Z"},
			{name: "yaml no zone fraction", format: "yaml", literal: "2026-01-02T03:04:05.5", want: "2026-01-02T03:04:05.5Z"},
			{name: "yaml space", format: "yaml", literal: "2026-01-02 03:04:05", want: "2026-01-02T03:04:05Z"},
			{name: "yaml date", format: "yaml", literal: "2026-01-02", want: "2026-01-02T00:00:00Z"},
			{name: "yaml quoted no zone", format: "yaml", literal: `"2026-01-02T03:04:05"`, want: "2026-01-02T03:04:05Z"},
			{name: "yaml quoted date", format: "yaml", literal: `'2026-01-02'`, want: "2026-01-02T00:00:00Z"},
			{name: "yaml number", format: "yaml", literal: "1767323045", wantErr: "cannot read this value as a date"},
			{name: "yaml text", format: "yaml", literal: "garbage", wantErr: `not a date: "garbage"`},
			{name: "json zulu", format: "json", literal: `"2026-01-02T03:04:05Z"`, want: "2026-01-02T03:04:05Z"},
			{name: "json offset", format: "json", literal: `"2026-01-02T03:04:05+02:00"`, want: "2026-01-02T01:04:05Z"},
			{name: "json no zone", format: "json", literal: `"2026-01-02T03:04:05"`, want: "2026-01-02T03:04:05Z"},
			{name: "json space", format: "json", literal: `"2026-01-02 03:04:05"`, want: "2026-01-02T03:04:05Z"},
			{name: "json date", format: "json", literal: `"2026-01-02"`, want: "2026-01-02T00:00:00Z"},
			{name: "json number", format: "json", literal: "1767323045", wantErr: "not a date"},
			{name: "json text", format: "json", literal: `"garbage"`, wantErr: `not a date: "garbage"`},
			{name: "toml zulu", format: "toml", literal: "2026-01-02T03:04:05Z", want: "2026-01-02T03:04:05Z"},
			{name: "toml offset", format: "toml", literal: "2026-01-02T03:04:05+02:00", want: "2026-01-02T01:04:05Z"},
			{name: "toml no zone", format: "toml", literal: "2026-01-02T03:04:05", want: "2026-01-02T03:04:05Z"},
			{name: "toml space", format: "toml", literal: "2026-01-02 03:04:05", want: "2026-01-02T03:04:05Z"},
			{name: "toml date", format: "toml", literal: "2026-01-02", want: "2026-01-02T00:00:00Z"},
			{name: "toml quoted no zone", format: "toml", literal: `"2026-01-02T03:04:05"`, want: "2026-01-02T03:04:05Z"},
			{name: "toml quoted offset", format: "toml", literal: `"2026-01-02T03:04:05+02:00"`, want: "2026-01-02T01:04:05Z"},
			{name: "toml number", format: "toml", literal: "1767323045", wantErr: "1767323045"},
			{name: "toml text", format: "toml", literal: `"garbage"`, wantErr: `not a date: "garbage"`},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				flags, err := dto.ConvertToFlagStruct([]byte(flagWithDate(tc.format, tc.literal)), tc.format)
				if tc.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), tc.wantErr)

					return
				}

				require.NoError(t, err)

				got := (*flags["f"].Scheduled)[0].Date
				require.NotNil(t, got)
				assert.Equal(t, tc.want, got.Time.Format(time.RFC3339Nano))
				assert.Equal(t, time.UTC, got.Location())
			})
		}
	})
}
