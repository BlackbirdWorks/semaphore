package valkeystore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
)

const defaultNote = "semaphore:usage:v1:retention"

func TestStore_Retentions(t *testing.T) {
	t.Parallel()

	good, err := layout.EncodeRetentions(2*time.Hour, 48*time.Hour, 72*time.Hour, now())
	require.NoError(t, err)

	tests := []struct {
		name    string
		prefix  string
		value   string
		seedKey string
		want    usage.Retentions
		wantOK  bool
	}{
		{
			name: "the note of the exporter", value: good, seedKey: defaultNote, wantOK: true,
			want: usage.Retentions{Hourly: 2 * time.Hour, Daily: 48 * time.Hour, LastUsed: 72 * time.Hour},
		},
		{
			name: "another prefix", prefix: "acme", value: good, seedKey: "acme:v1:retention", wantOK: true,
			want: usage.Retentions{Hourly: 2 * time.Hour, Daily: 48 * time.Hour, LastUsed: 72 * time.Hour},
		},
		{name: "no note"},
		{name: "a broken value", value: "{not json", seedKey: defaultNote},
		{name: "an unknown version", value: `{"version":9}`, seedKey: defaultNote},
		{name: "max int64 seconds", value: `{"version":1,"hourlySeconds":9223372036854775807}`, seedKey: defaultNote},
		{name: "negative seconds", value: `{"version":1,"hourlySeconds":3600,"dailySeconds":-1}`, seedKey: defaultNote},
		{name: "just over the limit", value: `{"version":1,"lastUsedSeconds":9223372037}`, seedKey: defaultNote},
		{
			name: "the largest valid value", value: `{"version":1,"dailySeconds":9223372036}`, seedKey: defaultNote,
			wantOK: true, want: usage.Retentions{Daily: 9223372036 * time.Second},
		},
		{
			name: "zero seconds", value: `{"version":1,"hourlySeconds":0,"dailySeconds":60}`, seedKey: defaultNote,
			wantOK: true, want: usage.Retentions{Daily: time.Minute},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)

			if tt.seedKey != "" {
				require.NoError(t, server.client.Do(t.Context(),
					server.client.B().Set().Key(tt.seedKey).Value(tt.value).Build()).Error())
			}

			store, newErr := valkeystore.New(server.client, valkeystore.WithKeyPrefix(tt.prefix))
			require.NoError(t, newErr)

			got, ok, readErr := store.Retentions(t.Context())
			require.NoError(t, readErr)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}
