package usage_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// TestClient_FlagsBetween_RetentionsApart: the two retentions are independent. A total uses, for each part of the
// period, the resolution that still holds the data: hourly buckets where the daily ones have expired (or are off),
// daily buckets where the hourly ones have.
func TestClient_FlagsBetween_RetentionsApart(t *testing.T) {
	t.Parallel()

	const hours = time.Hour

	tests := []struct {
		name        string
		opts        []usage.Option
		from, until time.Time
		wantCount   int64
		wantPartial bool
	}{
		{
			name: "hourly 168h, daily 24h: an hour that only hourly buckets hold",
			opts: []usage.Option{usage.WithHourlyRetention(168 * hours), usage.WithDailyRetention(24 * hours)},
			from: at(14, 18, 0), until: at(14, 19, 0), wantCount: 7,
		},
		{
			name: "hourly 30 days, daily 7 days: 20 days back",
			opts: []usage.Option{usage.WithHourlyRetention(30 * 24 * hours), usage.WithDailyRetention(7 * 24 * hours)},
			from: at(16, 12, 0).Add(-20 * 24 * hours), until: at(16, 12, 0), wantCount: 7 + 11 + 3,
		},
		{
			name: "hourly only, 30 days: 20 days back",
			opts: []usage.Option{usage.WithHourlyRetention(30 * 24 * hours), usage.WithDailyRetention(0)},
			from: at(16, 12, 0).Add(-20 * 24 * hours), until: at(16, 12, 0), wantCount: 7 + 11 + 3,
		},
		{
			name: "daily longer than hourly: days that only daily buckets hold",
			opts: []usage.Option{usage.WithHourlyRetention(48 * hours), usage.WithDailyRetention(30 * 24 * hours)},
			from: at(16, 12, 0).Add(-20 * 24 * hours), until: at(16, 12, 0), wantCount: 7 + 11 + 3,
		},
		{
			name: "older than both retentions is partial",
			opts: []usage.Option{usage.WithHourlyRetention(48 * hours), usage.WithDailyRetention(7 * 24 * hours)},
			from: at(16, 12, 0).Add(-20 * 24 * hours), until: at(16, 12, 0), wantCount: 3 + 7, wantPartial: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := usagetest.NewStore()
			seeded := usage.Flag{FlagSet: "a", Key: "f"}
			store.Add(seeded, at(14, 18, 30), 7)
			store.Add(seeded, at(16, 2, 0), 3)
			store.Add(seeded, at(16, 12, 0).Add(-20*24*hours).Add(30*time.Minute), 11)

			client := usage.New(store, append([]usage.Option{usage.WithClock(now)}, tt.opts...)...)

			win, err := client.FlagsBetween(t.Context(), tt.from, tt.until, seeded)
			require.NoError(t, err)
			require.Len(t, win.Totals, 1)
			assert.Equal(t, tt.wantCount, win.Totals[0].Count)
			assert.Equal(t, tt.wantPartial, win.Partial)
		})
	}
}

// An hourly series is bounded by the hourly retention alone: a shorter daily retention does not cut it.
func TestClient_SeriesBetween_HourlyWithShorterDaily(t *testing.T) {
	t.Parallel()

	store := usagetest.NewStore()
	seeded := usage.Flag{FlagSet: "a", Key: "f"}
	store.Add(seeded, at(14, 18, 30), 7)

	client := usage.New(store, usage.WithClock(now),
		usage.WithHourlyRetention(30*24*time.Hour), usage.WithDailyRetention(24*time.Hour))

	win, err := client.SeriesBetween(t.Context(), at(14, 18, 0), at(14, 20, 0), usage.Hour, seeded)
	require.NoError(t, err)
	require.Len(t, win.Series, 1)
	assert.Equal(t, []int64{7, 0}, []int64{win.Series[0].Buckets[0].Count, win.Series[0].Buckets[1].Count})
	assert.False(t, win.Partial)
}
