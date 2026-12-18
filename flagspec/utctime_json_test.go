package flagspec_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// TestUTCTime_UnmarshalJSON_Forms is every JSON form of a date that the reader accepted before its decoder got explicit
// options, and what it refused: the answers did not change.
func TestUTCTime_UnmarshalJSON_Forms(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		data    string
		want    string
		wantErr bool
	}{
		{name: "zulu", data: `"2026-01-02T03:04:05Z"`, want: utcZulu},
		{name: "offset", data: `"2026-01-02T03:04:05+02:00"`, want: "2026-01-02T01:04:05Z"},
		{name: "negative offset", data: `"2026-01-02T03:04:05-05:30"`, want: "2026-01-02T08:34:05Z"},
		{name: "no zone is UTC", data: `"2026-01-02T03:04:05"`, want: utcZulu},
		{name: "space separator", data: `"2026-01-02 03:04:05"`, want: utcZulu},
		{name: "day only", data: `"2026-01-02"`, want: "2026-01-02T00:00:00Z"},
		{name: "fractional seconds", data: `"2026-01-02T03:04:05.25Z"`, want: "2026-01-02T03:04:05.25Z"},
		{name: "fractional seconds without a zone", data: `"2026-01-02T03:04:05.5"`, want: "2026-01-02T03:04:05.5Z"},
		{name: "lower case t and z", data: `"2026-01-02t03:04:05z"`, wantErr: true},
		{name: "escaped colon", data: `"2026-01-02T03:04:05Z"`, want: utcZulu},
		{name: "surrounding space", data: " \"2026-01-02T03:04:05Z\"\n", want: utcZulu},
		{name: "a number", data: `1767323045`, wantErr: true},
		{name: "null", data: `null`, wantErr: true},
		{name: "an object", data: `{`, wantErr: true},
		{name: "a text that is no date", data: `"yesterday"`, wantErr: true},
		{name: "empty", data: ``, wantErr: true},
		{name: "unterminated", data: `"2026-01-02`, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got flagspec.UTCTime

			err := got.UnmarshalJSON([]byte(tt.data))
			if tt.wantErr {
				require.ErrorIs(t, err, flagspec.ErrNotADate)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Format(time.RFC3339Nano))
		})
	}
}

// TestUTCTime_UnmarshalJSON_TrailingValue is what follows the date: a second value is no part of a date.
func TestUTCTime_UnmarshalJSON_TrailingValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		data string
	}{
		{name: "a second string", data: `"2026-01-02T03:04:05Z" "2027-01-02T03:04:05Z"`},
		{name: "a number", data: `"2026-01-02T03:04:05Z" 1`},
		{name: "a comma", data: `"2026-01-02T03:04:05Z",`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var got flagspec.UTCTime

			require.ErrorIs(t, got.UnmarshalJSON([]byte(tt.data)), flagspec.ErrNotADate)
		})
	}
}

// TestUTCTime_JSONDocument is the date inside a document, read as the relay reads a flag file.
func TestUTCTime_JSONDocument(t *testing.T) {
	t.Parallel()

	type doc struct {
		When *flagspec.UTCTime `json:"when"`
	}

	var got doc

	require.NoError(t, jsonkit.Unmarshal([]byte(`{"when":"2026-01-02T03:04:05+02:00"}`), &got))
	assert.Equal(t, "2026-01-02T01:04:05Z", got.When.Format(time.RFC3339Nano))
	require.Error(t, jsonkit.Unmarshal([]byte(`{"when":1767323045}`), &got))
}
