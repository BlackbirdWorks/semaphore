package flagspec_test

import (
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	utcZulu   = "2026-01-02T03:04:05Z"
	utcOffset = "2026-01-02T03:04:05+02:00"
	utcNoZone = "2026-01-02T03:04:05"
	utcDay    = "2026-01-02"

	utcOffsetZulu  = "2026-01-02T01:04:05Z"
	utcDayMidnight = "2026-01-02T00:00:00Z"

	utcFirstYear = "0000-01-01T00:00:00Z"
	errNotADate  = "not a date"
)

func TestDatePattern_MatchesEveryTextThatParses(t *testing.T) {
	t.Parallel()

	pattern := regexp.MustCompile(flagspec.DatePattern)

	for _, text := range []string{
		utcZulu, utcOffset, utcNoZone, utcDay, "2026-01-02 03:04:05", "2026-01-02  03:04:05.5", "2026-01-02T03:04:05,5Z",
		"2026-01-02T03:04:05.123456789-05:30", utcFirstYear,
	} {
		_, err := flagspec.ParseUTC(text)
		require.NoError(t, err, text)
		assert.True(t, pattern.MatchString(text), text)
	}
}

func TestParse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		text    string
		want    string
		wantErr string
	}{
		{name: "zulu", text: utcZulu, want: utcZulu},
		{name: "offset", text: utcOffset, want: utcOffsetZulu},
		{name: "fraction and offset", text: "2026-01-02T03:04:05.25-05:30", want: "2026-01-02T08:34:05.25Z"},
		{name: "no zone", text: utcNoZone, want: utcZulu},
		{name: "no zone fraction", text: "2026-01-02T03:04:05.123456789", want: "2026-01-02T03:04:05.123456789Z"},
		{name: "space", text: "2026-01-02 03:04:05", want: utcZulu},
		{name: "space and zone is refused as before", text: "2026-01-02 03:04:05+01:00", wantErr: errNotADate},
		{name: "date", text: utcDay, want: utcDayMidnight},
		{name: "epoch", text: "1767323045", wantErr: `not a date: "1767323045"`},
		{name: "no text", text: "", wantErr: `not a date: ""`},
		{name: "month 13", text: "2026-13-02", wantErr: `not a date: "2026-13-02"`},
		{name: "first year", text: utcFirstYear, want: utcFirstYear},
		{name: "before the first year", text: "0000-01-01T00:00:00+01:00", wantErr: errNotADate},
		{name: "after the last year", text: "9999-12-31T23:00:00-02:00", wantErr: errNotADate},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := flagspec.ParseUTC(tt.text)
			if tt.wantErr != "" {
				require.ErrorIs(t, err, flagspec.ErrNotADate)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Format(time.RFC3339Nano))
			assert.Equal(t, time.UTC, got.Location())
		})
	}
}

// TestTime_RoundTrip is a date through each format: what is written reads back as the same instant, in UTC.
func TestTime_RoundTrip(t *testing.T) {
	t.Parallel()

	type doc struct {
		When *flagspec.UTCTime `json:"when" yaml:"when"`
	}

	want := flagspec.UTCOf(time.Date(2026, 1, 2, 3, 4, 5, 6, time.FixedZone("x", 7200)))

	t.Run("json", func(t *testing.T) {
		t.Parallel()

		out, err := jsonkit.Marshal(doc{When: &want})
		require.NoError(t, err)
		assert.JSONEq(t, `{"when":"2026-01-02T01:04:05.000000006Z"}`, string(out))

		var got doc

		require.NoError(t, jsonkit.Unmarshal(out, &got))
		assert.Equal(t, doc{When: &want}, got)
	})

	t.Run("yaml", func(t *testing.T) {
		t.Parallel()

		out, err := yaml.Marshal(doc{When: &want})
		require.NoError(t, err)
		assert.Equal(t, "when: \"2026-01-02T01:04:05.000000006Z\"\n", string(out))

		var got doc

		require.NoError(t, yaml.Unmarshal(out, &got))
		assert.Equal(t, doc{When: &want}, got)
	})
}

func FuzzParse(f *testing.F) {
	for _, seed := range []string{
		utcZulu, utcOffset, utcNoZone, "2026-01-02 03:04:05.5",
		utcDay, "", "x", "2026-01-02T03:04:05.123456789-05:30",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, text string) {
		got, err := flagspec.ParseUTC(text)
		if err != nil {
			return
		}

		assert.Equal(t, time.UTC, got.Location())

		// writing the value and reading it again gives the same instant
		out, err := got.MarshalText()
		require.NoError(t, err)

		again, err := flagspec.ParseUTC(string(out))
		require.NoError(t, err)
		assert.True(t, got.Equal(again.Time))

		// a text with an explicit zone is the instant that the standard library reads
		std, stdErr := time.Parse(time.RFC3339Nano, text)
		if stdErr == nil {
			assert.True(t, std.Equal(got.Time))
		}
	})
}

// TestUTCTime_UnmarshalTOML is the raw value of a TOML key (the form that go-toml hands over): a date, a date-time with
// or without an offset, a time of day, a string, and what is no date.
func TestUTCTime_UnmarshalTOML(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr string
	}{
		{name: "offset date-time", raw: utcOffset, want: utcOffsetZulu},
		{name: "local date-time", raw: utcNoZone, want: utcZulu},
		{name: "local date", raw: utcDay, want: utcDayMidnight},
		{name: "time of day", raw: "12:00:30.5", want: "0000-01-01T12:00:30.5Z"},
		{name: "basic string", raw: `"2026-01-02 03:04:05"`, want: utcZulu},
		{name: "lower case t and z", raw: "2026-01-02t03:04:05z", want: utcZulu},
		{name: "triple basic string", raw: `"""2026-01-02T03:04:05Z"""`, want: utcZulu},
		{name: "triple basic string on a new line", raw: "\"\"\"\n2026-01-02T03:04:05Z\"\"\"", want: utcZulu},
		{name: "triple literal string", raw: `'''2026-01-02T03:04:05'''`, want: utcZulu},
		{name: "literal string", raw: `'2026-01-02T03:04:05'`, want: utcZulu},
		{name: "number", raw: "1767323045", wantErr: `not a date: "1767323045"`},
		{name: "text", raw: `"yesterday"`, wantErr: `not a date: "yesterday"`},
		{name: "broken string", raw: `"2026\q"`, wantErr: `not a date: "2026\q"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got flagspec.UTCTime

			err := got.UnmarshalTOML([]byte(tt.raw))
			if tt.wantErr != "" {
				require.ErrorIs(t, err, flagspec.ErrNotADate)
				assert.Contains(t, err.Error(), tt.wantErr)

				var dateErr *flagspec.TOMLDateError

				require.ErrorAs(t, err, &dateErr)
				assert.Equal(t, tt.raw, dateErr.Raw)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Format(time.RFC3339Nano))
		})
	}
}

// TestUTCTime_UnmarshalErrors is what the text, JSON and YAML readers refuse.
func TestUTCTime_UnmarshalErrors(t *testing.T) {
	t.Parallel()

	var date flagspec.UTCTime

	require.ErrorIs(t, date.UnmarshalText([]byte("soon")), flagspec.ErrNotADate)
	require.ErrorIs(t, date.UnmarshalJSON([]byte("1767323045")), flagspec.ErrNotADate)
	require.ErrorIs(t, date.UnmarshalJSON([]byte(`{`)), flagspec.ErrNotADate)

	type doc struct {
		When *flagspec.UTCTime `yaml:"when"`
	}

	for name, text := range map[string]string{
		nameANumber:      "when: 1767323045",
		"a sequence":     "when: [2026-01-02]",
		"a boolean":      "when: true",
		"bad text":       "when: yesterday",
		"bad nested":     "when: \"2026-13-45\"",
		"past year 9999": "when: 9999-12-31T23:00:00-02:00",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var got doc

			err := yaml.Unmarshal([]byte(text), &got)
			require.Error(t, err)
			assert.Contains(t, err.Error(), errNotADate)
		})
	}

	var got doc

	require.NoError(t, yaml.Unmarshal([]byte("when: 2026-01-02 03:04:05\n"), &got))
	assert.Equal(t, utcZulu, got.When.Format(time.RFC3339Nano))

	require.NoError(t, yaml.Unmarshal([]byte("when: 2030-1-1T12:00:00Z\n"), &got))
	assert.Equal(t, "2030-01-01T12:00:00Z", got.When.Format(time.RFC3339Nano))
}
