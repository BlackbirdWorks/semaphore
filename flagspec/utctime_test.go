package flagspec_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/flagspec"
)

func TestParse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		text    string
		want    string
		wantErr string
	}{
		{name: "zulu", text: "2026-01-02T03:04:05Z", want: "2026-01-02T03:04:05Z"},
		{name: "offset", text: "2026-01-02T03:04:05+02:00", want: "2026-01-02T01:04:05Z"},
		{name: "fraction and offset", text: "2026-01-02T03:04:05.25-05:30", want: "2026-01-02T08:34:05.25Z"},
		{name: "no zone", text: "2026-01-02T03:04:05", want: "2026-01-02T03:04:05Z"},
		{name: "no zone fraction", text: "2026-01-02T03:04:05.123456789", want: "2026-01-02T03:04:05.123456789Z"},
		{name: "space", text: "2026-01-02 03:04:05", want: "2026-01-02T03:04:05Z"},
		{name: "space and zone", text: "2026-01-02 03:04:05+01:00", want: "2026-01-02T02:04:05Z"},
		{name: "date", text: "2026-01-02", want: "2026-01-02T00:00:00Z"},
		{name: "epoch", text: "1767323045", wantErr: `not a date: "1767323045"`},
		{name: "empty", text: "", wantErr: `not a date: ""`},
		{name: "month 13", text: "2026-13-02", wantErr: `not a date: "2026-13-02"`},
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
		assert.Equal(t, "when: 2026-01-02T01:04:05.000000006Z\n", string(out))

		var got doc

		require.NoError(t, yaml.Unmarshal(out, &got))
		assert.Equal(t, doc{When: &want}, got)
	})
}

func FuzzParse(f *testing.F) {
	for _, seed := range []string{
		"2026-01-02T03:04:05Z", "2026-01-02T03:04:05+02:00", "2026-01-02T03:04:05", "2026-01-02 03:04:05.5",
		"2026-01-02", "", "x", "2026-01-02T03:04:05.123456789-05:30",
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
