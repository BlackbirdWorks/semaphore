package flagcheck_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

const (
	formatTOML = "toml"

	dateZulu      = "2030-01-01T12:00:00Z"
	dateTen       = "2030-01-01T10:00:00Z"
	dateNanos     = "2030-01-01T12:00:00.123456789Z"
	nameZulu      = "zulu"
	nameOffset    = "offset"
	dateOffset    = "2030-01-01T12:00:00+02:00"
	dateNoZone    = "2030-01-01T12:00:00"
	dateSpaceZone = "2030-01-01 12:00:00Z"
	dateSpace     = "2030-01-01 12:00:00"
	dateOnly      = "2030-01-01"
	dateDay       = "2030-01-01T00:00:00Z"
	dateShort     = "2030-1-1T12:00:00Z"
	dateLower     = "2030-01-01t12:00:00z"
)

func quoted(text string) string { return `"` + text + `"` }

// dateDocument is a flag file with one scheduled step whose date is written as literal: the text of the date as it
// appears in the file, quotes included.
func dateDocument(format, literal string) string {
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

// Every form of a date that a flag file can hold, in each of the three formats. The decoders are the ones of GO
// Feature Flag (the YAML, JSON and TOML libraries decoding into a [time.Time]), so what they accept is what that
// project accepts, with the same zone (but for a TOML date with no offset, which is UTC here):
//   - JSON, and a quoted YAML or TOML value: RFC 3339 with a time zone, nothing else;
//   - an unquoted YAML value: a YAML timestamp, so a date, or a date and time without a zone, is UTC;
//   - an unquoted TOML value: a TOML date-time; one without an offset, and a date, are read as UTC.
//
// wantCheck is the text of flagcheck.Check, wantDecode the text of the decoder of the relay.
func TestCheck_Dates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		format  string
		name    string
		literal string
		wantUTC string
		// wantText is the text of the date that the refusal shows; wantRefused says that the date is refused
		wantText    string
		wantRefused bool
	}{
		{format: formatYAML, name: nameZulu, literal: dateZulu, wantUTC: dateZulu},
		{format: formatYAML, name: nameOffset, literal: dateOffset, wantUTC: dateTen},
		{format: formatYAML, name: "nanoseconds", literal: dateNanos, wantUTC: dateNanos},
		{format: formatYAML, name: "no zone", literal: dateNoZone, wantUTC: dateZulu},
		{format: formatYAML, name: "space", literal: dateSpace, wantUTC: dateZulu},
		{
			format: formatYAML, name: "space and zone", literal: dateSpaceZone, wantRefused: true,
			wantText: dateSpaceZone,
		},
		{format: formatTOML, name: "no seconds", literal: "2030-01-01T12:00", wantUTC: "2030-01-01T12:00:00Z"},
		{
			format:      formatTOML,
			name:        "quoted time of day",
			literal:     `"13:14:15"`,
			wantRefused: true,
			wantText:    "13:14:15",
		},
		{format: formatYAML, name: "date only", literal: dateOnly, wantUTC: dateDay},
		{format: formatYAML, name: "short month and day", literal: dateShort, wantUTC: dateZulu},
		{format: formatYAML, name: "quoted zulu", literal: quoted(dateZulu), wantUTC: dateZulu},
		{format: formatYAML, name: "quoted no zone", literal: quoted(dateNoZone), wantUTC: dateZulu},
		{format: formatYAML, name: "quoted space", literal: quoted(dateSpace), wantUTC: dateZulu},
		{format: formatYAML, name: "quoted date only", literal: quoted(dateOnly), wantUTC: dateDay},
		{format: formatYAML, name: "lower case t and z", literal: dateLower, wantRefused: true, wantText: dateLower},
		{
			format:      formatYAML,
			name:        "no seconds",
			literal:     "2030-01-01T12:00Z",
			wantRefused: true,
			wantText:    "2030-01-01T12:00Z",
		},
		{format: formatYAML, name: "unix seconds", literal: "1893499200", wantRefused: true, wantText: ""},
		{format: formatJSON, name: nameZulu, literal: quoted(dateZulu), wantUTC: dateZulu},
		{format: formatJSON, name: nameOffset, literal: quoted(dateOffset), wantUTC: dateTen},
		{format: formatJSON, name: "nanoseconds", literal: quoted(dateNanos), wantUTC: dateNanos},
		{format: formatJSON, name: "no zone", literal: quoted(dateNoZone), wantUTC: dateZulu},
		{format: formatJSON, name: "space", literal: quoted(dateSpace), wantUTC: dateZulu},
		{format: formatJSON, name: "date only", literal: quoted(dateOnly), wantUTC: dateDay},
		{
			format:      formatJSON,
			name:        "lower case t and z",
			literal:     quoted(dateLower),
			wantRefused: true,
			wantText:    dateLower,
		},
		{format: formatJSON, name: "number", literal: "1893499200", wantRefused: true, wantText: ""},
		{format: formatTOML, name: nameZulu, literal: dateZulu, wantUTC: dateZulu},
		{format: formatTOML, name: nameOffset, literal: dateOffset, wantUTC: dateTen},
		{format: formatTOML, name: "space and zone", literal: dateSpaceZone, wantUTC: dateZulu},
		{format: formatTOML, name: "local date time", literal: dateNoZone, wantUTC: dateZulu},
		{format: formatTOML, name: "local space", literal: dateSpace, wantUTC: dateZulu},
		{format: formatTOML, name: "local date", literal: dateOnly, wantUTC: dateDay},
		{format: formatTOML, name: "quoted zulu", literal: quoted(dateZulu), wantUTC: dateZulu},
		{format: formatTOML, name: "quoted no zone", literal: quoted(dateNoZone), wantUTC: dateZulu},
		{format: formatTOML, name: "quoted date only", literal: quoted(dateOnly), wantUTC: dateDay},
		{format: formatTOML, name: "short month", literal: dateShort, wantRefused: true, wantText: dateShort},
	}

	for _, tt := range tests {
		t.Run(tt.format+" "+tt.name, func(t *testing.T) {
			t.Parallel()

			body := dateDocument(tt.format, tt.literal)

			checkErr := flagcheck.Check([]byte(body), tt.format)
			flags, decodeErr := dto.ConvertToFlagStruct([]byte(body), tt.format)

			if tt.wantRefused {
				require.ErrorIs(t, checkErr, flagcheck.ErrInvalid)

				// the message names the flag, and for YAML and JSON the field path (TOML gives the flag and the text)
				if tt.format == formatTOML {
					require.ErrorContains(t, checkErr, `flag "f"`)
				} else {
					require.ErrorContains(t, checkErr, "f.scheduledRollout[0].date")
				}

				require.Error(t, decodeErr)
				require.ErrorContains(t, decodeErr, flagspec.ErrNotADate.Error())
				assert.NotContains(t, checkErr.Error(), "::", "one colon between the flag and the forms")

				if tt.wantText != "" {
					// the loader shows the text; the linter and the relay status name the place and never repeat it
					assert.NotContains(t, checkErr.Error(), tt.wantText)
					assert.Contains(t, decodeErr.Error(), tt.wantText)
				}

				return
			}

			require.NoError(t, checkErr)
			require.NoError(t, decodeErr)

			got := (*flags["f"].Scheduled)[0].Date
			require.NotNil(t, got)

			want, err := time.Parse(time.RFC3339Nano, tt.wantUTC)
			require.NoError(t, err)
			assert.True(t, want.Equal(got.Time), "want %s, got %s", want, got)
		})
	}
}

// An experimentation whose end is before its start is accepted, as GO Feature Flag accepts it (the flag is disabled at
// every date, and the engine warns about it when it validates the flag).
func TestCheck_ExperimentationEndsBeforeItStarts(t *testing.T) {
	t.Parallel()

	body := "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n" +
		"  experimentation: {start: 2030-02-01T00:00:00Z, end: 2030-01-01T00:00:00Z}\n"

	require.NoError(t, flagcheck.Check([]byte(body), formatYAML))
}

// A flag file read once into a tree decodes its dates as the file does: the same instant, zone-less or not.
func TestDecodeTree_Dates(t *testing.T) {
	t.Parallel()

	for _, format := range []string{formatYAML, formatJSON} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()

			tree, err := flagspec.ParseFlagsTree([]byte(dateDocument(format, quoted(dateNoZone))))
			require.NoError(t, err)

			entries, _ := tree.Entries()

			decoded, err := flagcheck.DecodeTree(tree, entries)
			require.NoError(t, err)
			require.NoError(t, decoded.Check())

			got := (*decoded.Flags()["f"].Scheduled)[0].Date
			require.NotNil(t, got)
			assert.Equal(t, dateZulu, got.Format(time.RFC3339Nano))
		})
	}

	empty, err := flagspec.ParseFlagsTree([]byte(`{}`))
	require.NoError(t, err)

	decoded, err := flagcheck.DecodeTree(empty, nil)
	require.NoError(t, err)
	assert.Empty(t, decoded.Flags())
}

// A flag or a value that is called "not a date" does not make another failure a date failure.
func TestCheck_DateNamedFlagIsNoDateFailure(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		formatTOML: "[\"not a date\"]\ndisable = \"wrong\"\n",
		formatYAML: "\"not a date\":\n  disable: \"not a date\"\n",
		formatJSON: `{"not a date":{"disable":"not a date"}}`,
	}

	for format, body := range tests {
		t.Run(format, func(t *testing.T) {
			t.Parallel()

			err := flagcheck.Check([]byte(body), format)
			require.ErrorIs(t, err, flagcheck.ErrInvalid)
			assert.NotContains(t, err.Error(), flagspec.DateForms)
		})
	}
}

// A TOML date failure names its flag when one flag holds the text, and names none, with one colon, when two flags do.
func TestCheck_TOMLDateFlagNaming(t *testing.T) {
	t.Parallel()

	const (
		one = "[f]\n[[f.scheduledRollout]]\ndate = \"yesterday\"\n"
		two = "[a]\n[[a.scheduledRollout]]\ndate = \"yesterday\"\n[b]\n[[b.scheduledRollout]]\ndate = \"yesterday\"\n"
	)

	err := flagcheck.Check([]byte(one), formatTOML)
	require.ErrorIs(t, err, flagcheck.ErrInvalid)
	assert.Contains(t, err.Error(), `flag "f": `+flagspec.DateForms)

	err = flagcheck.Check([]byte(two), formatTOML)
	require.ErrorIs(t, err, flagcheck.ErrInvalid)
	assert.NotContains(t, err.Error(), `flag "`)
	assert.Contains(t, err.Error(), flagspec.DateForms)
	assert.NotContains(t, err.Error(), "yesterday")
}
