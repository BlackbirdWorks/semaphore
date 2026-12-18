package layout_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
)

func TestRetentions_RoundTrip(t *testing.T) {
	t.Parallel()

	stamp := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)

	value, err := layout.EncodeRetentions(time.Hour, 24*time.Hour, 0, stamp)
	require.NoError(t, err)

	got, err := layout.DecodeRetentions(value)
	require.NoError(t, err)
	assert.Equal(t, layout.Retentions{
		Version: layout.RetentionVersion, HourlySeconds: 3600, DailySeconds: 86400, UpdatedAt: stamp,
	}, got)
}

func TestDecodeRetentions_Refuses(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, value string }{
		{name: "empty", value: ""},
		{name: "not json", value: "{nope"},
		{name: "unknown version", value: `{"version":2}`},
		{name: "no version", value: `{"hourlySeconds":1}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := layout.DecodeRetentions(tt.value)
			require.ErrorIs(t, err, layout.ErrBadRetentions)
		})
	}
}

func TestLayout_RetentionKey(t *testing.T) {
	t.Parallel()

	keys, err := layout.New("acme")
	require.NoError(t, err)
	assert.Equal(t, "acme:v1:retention", keys.RetentionKey())
}

func TestEncodeRetentions_Bytes(t *testing.T) {
	t.Parallel()

	stamp := time.Date(2099, 6, 15, 12, 0, 0, 0, time.FixedZone("x", 3600))

	value, err := layout.EncodeRetentions(time.Hour, 24*time.Hour, 0, stamp)
	require.NoError(t, err)
	// the order of the members is part of the note: other replicas compare the text
	want := `{"updatedAt":"2099-06-15T11:00:00Z","hourlySeconds":3600,"dailySeconds":86400,` +
		`"lastUsedSeconds":0,"version":1}`
	assert.Equal(t, want, value)
}

// The note is read as every other JSON input of the relay is (pkgs/jsonkit): a repeated member takes its last
// value and a name in another case fills its field. The note that main refused for either is read now; only the
// canonical names are ever written, so no stored note reads differently.
func TestDecodeRetentions_NameRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
		want  int64
	}{
		{name: "canonical names", value: `{"version":1,"hourlySeconds":7}`, want: 7},
		{
			name:  "repeated name, the last value wins",
			value: `{"version":1,"hourlySeconds":3,"hourlySeconds":7}`,
			want:  7,
		},
		{name: "name in another case", value: `{"Version":1,"HourlySeconds":7}`, want: 7},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := layout.DecodeRetentions(tt.value)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.HourlySeconds)
		})
	}
}
