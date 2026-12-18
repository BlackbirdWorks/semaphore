package usage_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// TestClient_RetentionSource_allTold: a source is read when one of the three retentions is not told, and not at all
// when all three are; the horizon is the told one in every case, and a call that has ended is refused as before.
func TestClient_RetentionSource_allTold(t *testing.T) {
	t.Parallel()

	hourly, daily, lastUsed := usage.WithHourlyRetention(time.Hour), usage.WithDailyRetention(24*time.Hour),
		usage.WithLastUsedRetention(24*time.Hour)

	tests := []struct {
		name      string
		told      []usage.Option
		wantReads int64
	}{
		{name: "none told", told: nil, wantReads: 1},
		{name: "hourly and daily", told: []usage.Option{hourly, daily}, wantReads: 1},
		{name: "hourly and last used", told: []usage.Option{hourly, lastUsed}, wantReads: 1},
		{name: "daily and last used", told: []usage.Option{daily, lastUsed}, wantReads: 1},
		{name: "all three", told: []usage.Option{hourly, daily, lastUsed}, wantReads: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := &announced{found: true, note: usage.Retentions{Hourly: 7 * time.Hour, LastUsed: 48 * time.Hour}}
			with := newRig(append([]usage.Option{usage.WithRetentionSource(source)}, tt.told...)...)

			for range 3 {
				_, err := with.client.Horizon(t.Context())
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantReads, source.reads.Load(), "reads of the source")

			cancelled, cancel := context.WithCancel(t.Context())
			cancel()

			_, err := with.client.Horizon(cancelled)
			assert.ErrorIs(t, err, context.Canceled)
		})
	}
}

// With every retention told, the answers are the told ones whatever the source holds.
func TestClient_RetentionSource_allToldWins(t *testing.T) {
	t.Parallel()

	note := usage.Retentions{Hourly: time.Minute, Daily: time.Minute, LastUsed: time.Minute}
	source := &announced{found: true, note: note}
	with := newRig(usage.WithRetentionSource(source), usage.WithHourlyRetention(time.Hour),
		usage.WithDailyRetention(48*time.Hour), usage.WithLastUsedRetention(24*time.Hour))

	horizon, err := with.client.Horizon(t.Context())
	require.NoError(t, err)
	assert.Equal(t, now().Add(-24*time.Hour), horizon)
}
