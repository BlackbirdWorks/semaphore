package flagcheck_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/flagcheck"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
)

const (
	formatTOML = "toml"

	dateZulu     = "2030-01-01T12:00:00Z"
	dateTen      = "2030-01-01T10:00:00Z"
	dateNanos    = "2030-01-01T12:00:00.123456789Z"
	nameZulu     = "zulu"
	nameOffset   = "offset"
	dateOffset   = "2030-01-01T12:00:00+02:00"
	dateNoZone   = "2030-01-01T12:00:00"
	dateSpace    = "2030-01-01 12:00:00"
	dateOnly     = "2030-01-01"
	localLayout  = "2006-01-02T15:04:05"
	checkPrefix  = "flagcheck: invalid flag file: decoding the flags: "
	timestampMsg = "expected a timestamp: RFC 3339 with a time zone, such as 2030-01-01T12:00:00Z or " +
		"2030-01-01T12:00:00+02:00"
	// Only an unquoted YAML value gets the hint: JSON and quoted values never are unquoted.
	timestampMsgYAML = timestampMsg + " (YAML also reads an unquoted 2030-01-01 12:00:00 or 2030-01-01 as UTC)"

	// What Check says of a date that is not read, by format.
	checkYAML       = checkPrefix + "f.scheduledRollout[0].date: " + timestampMsgYAML + " (line 5)"
	checkYAMLQuoted = checkPrefix + "f.scheduledRollout[0].date: " + timestampMsg + " (line 5)"
	checkJSON       = checkPrefix + "f.scheduledRollout[0].date: " + timestampMsg
	checkTOML       = checkPrefix + "invalid TOML at line 8, column 8: a date is not read in f.scheduledRollout.date: " +
		"an unquoted TOML date-time such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00 " +
		"(a date-time without an offset is read in the local time zone of the process)"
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
// project accepts, with the same zone:
//   - JSON, and a quoted YAML or TOML value: RFC 3339 with a time zone, nothing else;
//   - an unquoted YAML value: a YAML timestamp, so a date, or a date and time without a zone, is UTC;
//   - an unquoted TOML value: a TOML date-time; one without an offset is read in the local zone of the process.
//
// wantCheck is the text of flagcheck.Check, wantDecode the text of the decoder of the relay.
func TestCheck_Dates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		format     string
		name       string
		literal    string
		wantUTC    string
		wantLocal  string
		wantCheck  string
		wantDecode string
	}{
		{
			format: formatYAML, name: nameZulu,
			literal: dateZulu,
			wantUTC: dateZulu,
		},
		{
			format: formatYAML, name: nameOffset,
			literal: dateOffset,
			wantUTC: dateTen,
		},
		{
			format: formatYAML, name: "nanoseconds",
			literal: dateNanos,
			wantUTC: dateNanos,
		},
		{
			format: formatYAML, name: "no zone",
			literal:   dateNoZone,
			wantCheck: checkYAML,
			wantDecode: "decoding the flags: parsing time \"2030-01-01T12:00:00\" as \"2006-01-02T" +
				"15:04:05Z07:00\": cannot parse \"\" as \"Z07:00\"",
		},
		{
			format: formatYAML, name: "space",
			literal: dateSpace,
			wantUTC: dateZulu,
		},
		{
			format: formatYAML, name: "space and zone",
			literal:   "2030-01-01 12:00:00Z",
			wantCheck: checkYAML,
			wantDecode: "decoding the flags: parsing time \"2030-01-01 12:00:00Z\" as \"2006-01-02" +
				"T15:04:05Z07:00\": cannot parse \" 12:00:00Z\" as \"T\"",
		},
		{
			format: formatYAML, name: "date only",
			literal: dateOnly,
			wantUTC: "2030-01-01T00:00:00Z",
		},
		{
			format: formatYAML, name: "short month and day",
			literal: "2030-1-1T12:00:00Z",
			wantUTC: dateZulu,
		},
		{
			format: formatYAML, name: "lower case t and z",
			literal:   "2030-01-01t12:00:00z",
			wantCheck: checkYAML,
			wantDecode: "decoding the flags: parsing time \"2030-01-01t12:00:00z\" as \"2006-01-02" +
				"T15:04:05Z07:00\": cannot parse \"t12:00:00z\" as \"T\"",
		},
		{
			format: formatYAML, name: "no seconds",
			literal:   "2030-01-01T12:00Z",
			wantCheck: checkYAML,
			wantDecode: "decoding the flags: parsing time \"2030-01-01T12:00Z\" as \"2006-01-02T15" +
				":04:05Z07:00\": cannot parse \"Z\" as \":\"",
		},
		{
			format: formatYAML, name: "unix seconds",
			literal:   "1893499200",
			wantCheck: checkYAML,
			wantDecode: "decoding the flags: parsing time \"1893499200\" as \"2006-01-02T15:04:05Z" +
				"07:00\": cannot parse \"499200\" as \"-\"",
		},
		{
			format: formatYAML, name: "quoted zulu",
			literal: quoted(dateZulu),
			wantUTC: dateZulu,
		},
		{
			format: formatYAML, name: "quoted no zone",
			literal:   quoted(dateNoZone),
			wantCheck: checkYAMLQuoted,
			wantDecode: "decoding the flags: parsing time \"2030-01-01T12:00:00\" as \"2006-01-02T" +
				"15:04:05Z07:00\": cannot parse \"\" as \"Z07:00\"",
		},
		{
			format: formatYAML, name: "quoted space",
			literal:   quoted(dateSpace),
			wantCheck: checkYAMLQuoted,
			wantDecode: "decoding the flags: parsing time \"2030-01-01 12:00:00\" as \"2006-01-02T" +
				"15:04:05Z07:00\": cannot parse \" 12:00:00\" as \"T\"",
		},
		{
			format: formatYAML, name: "quoted date only",
			literal:   quoted(dateOnly),
			wantCheck: checkYAMLQuoted,
			wantDecode: "decoding the flags: parsing time \"2030-01-01\" as \"2006-01-02T15:04:05Z" +
				"07:00\": cannot parse \"\" as \"T\"",
		},
		{
			format: formatJSON, name: nameZulu,
			literal: quoted(dateZulu),
			wantUTC: dateZulu,
		},
		{
			format: formatJSON, name: nameOffset,
			literal: quoted(dateOffset),
			wantUTC: dateTen,
		},
		{
			format: formatJSON, name: "nanoseconds",
			literal: quoted(dateNanos),
			wantUTC: dateNanos,
		},
		{
			format: formatJSON, name: "no zone",
			literal:   quoted(dateNoZone),
			wantCheck: checkJSON,
			wantDecode: "decoding the flags: json: cannot unmarshal JSON string into Go time.Time within " +
				"\"/f/scheduledRollout/0/date\": parsing time \"2030-01-01T12:00:00\" as \"2006-01-02T" +
				"15:04:05Z07:00\": cannot parse \"\" as \"Z07:00\"",
		},
		{
			format: formatJSON, name: "space",
			literal:   quoted(dateSpace),
			wantCheck: checkJSON,
			wantDecode: "decoding the flags: json: cannot unmarshal JSON string into Go time.Time within " +
				"\"/f/scheduledRollout/0/date\": parsing time \"2030-01-01 12:00:00\" as \"2006-01-02T" +
				"15:04:05Z07:00\": cannot parse \" 12:00:00\" as \"T\"",
		},
		{
			format: formatJSON, name: "date only",
			literal:   quoted(dateOnly),
			wantCheck: checkJSON,
			wantDecode: "decoding the flags: json: cannot unmarshal JSON string into Go time.Time within " +
				"\"/f/scheduledRollout/0/date\": parsing time \"2030-01-01\" as \"2006-01-02T15:04:05Z" +
				"07:00\": cannot parse \"\" as \"T\"",
		},
		{
			format: formatJSON, name: "lower case t and z",
			literal:   `"2030-01-01t12:00:00z"`,
			wantCheck: checkJSON,
			wantDecode: "decoding the flags: json: cannot unmarshal JSON string into Go time.Time within " +
				"\"/f/scheduledRollout/0/date\": parsing time \"2030-01-01t12:00:00z\" as \"2006-01-02" +
				"T15:04:05Z07:00\": cannot parse \"t12:00:00z\" as \"T\"",
		},
		{
			format: formatJSON, name: "number",
			literal: "1893499200",
			wantCheck: checkPrefix + "invalid JSON at byte 93: a number where time.Time is expected " +
				"(field f.scheduledRollout.0.date)",
			wantDecode: "decoding the flags: json: cannot unmarshal JSON number into Go time.Time within " +
				"\"/f/scheduledRollout/0/date\"",
		},
		{
			format: formatTOML, name: nameZulu,
			literal: dateZulu,
			wantUTC: dateZulu,
		},
		{
			format: formatTOML, name: nameOffset,
			literal: dateOffset,
			wantUTC: dateTen,
		},
		{
			format: formatTOML, name: "space and zone",
			literal: "2030-01-01 12:00:00Z",
			wantUTC: dateZulu,
		},
		{
			format: formatTOML, name: "local date time",
			literal:   dateNoZone,
			wantLocal: "2030-01-01T12:00:00",
		},
		{
			format: formatTOML, name: "local space",
			literal:   dateSpace,
			wantLocal: "2030-01-01T12:00:00",
		},
		{
			format: formatTOML, name: "local date",
			literal:   dateOnly,
			wantLocal: "2030-01-01T00:00:00",
		},
		{
			format: formatTOML, name: "short month",
			literal:   "2030-1-1T12:00:00Z",
			wantCheck: checkTOML,
			wantDecode: "decoding the flags: toml: dates are expected to have the format YYYY-M" +
				"M-DD",
		},
		{
			format: formatTOML, name: "quoted zulu",
			literal: quoted(dateZulu),
			wantUTC: dateZulu,
		},
		{
			format: formatTOML, name: "quoted no zone",
			literal:   quoted(dateNoZone),
			wantCheck: checkTOML,
			wantDecode: "decoding the flags: toml: parsing time \"2030-01-01T12:00:00\" as \"2006-" +
				"01-02T15:04:05Z07:00\": cannot parse \"\" as \"Z07:00\"",
		},
		{
			format: formatTOML, name: "quoted date only",
			literal:   quoted(dateOnly),
			wantCheck: checkTOML,
			wantDecode: "decoding the flags: toml: parsing time \"2030-01-01\" as \"2006-01-02T15:" +
				"04:05Z07:00\": cannot parse \"\" as \"T\"",
		},
	}

	for _, tt := range tests {
		t.Run(tt.format+" "+tt.name, func(t *testing.T) {
			t.Parallel()

			body := dateDocument(tt.format, tt.literal)

			checkErr := flagcheck.Check([]byte(body), tt.format)
			flags, decodeErr := dto.ConvertToFlagStruct([]byte(body), tt.format)

			if tt.wantCheck != "" {
				require.EqualError(t, checkErr, tt.wantCheck)
				require.Error(t, decodeErr)
				assert.Equal(t, tt.wantDecode, normalizeVerb(decodeErr))

				return
			}

			require.NoError(t, checkErr)
			require.NoError(t, decodeErr)

			got := (*flags["f"].Scheduled)[0].Date
			require.NotNil(t, got)

			if tt.wantLocal != "" {
				assert.Equal(t, tt.wantLocal, got.Format(localLayout), "the wall clock time of the file")
				// The instant is the wall clock text read in the zone of the process (not UTC, unless that is the zone).
				wantLocal, perr := time.ParseInLocation(localLayout, tt.wantLocal, time.Now().Location())
				require.NoError(t, perr)
				assert.True(t, wantLocal.Equal(*got), "want %s, got %s", wantLocal, got)

				return
			}

			want, err := time.Parse(time.RFC3339Nano, tt.wantUTC)
			require.NoError(t, err)
			assert.True(t, want.Equal(*got), "want %s, got %s", want, got)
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

// normalizeVerb is the text of the error with the verb "cannot" in place of the "unable to" that encoding/json/v2
// chooses at random for each process.
func normalizeVerb(err error) string {
	return strings.ReplaceAll(err.Error(), "json: unable to ", "json: cannot ")
}
