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
