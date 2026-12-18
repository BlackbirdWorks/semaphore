package usage_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// reads records the resolution and first instant of every Counts call.
type reads struct {
	usage.Store

	mu    sync.Mutex
	calls []read
}

type read struct {
	from time.Time
	res  usage.Granularity
}

func (r *reads) Counts(
	ctx context.Context, set string, res usage.Granularity, from, until time.Time, keys []string,
) ([]usage.KeySeries, error) {
	r.mu.Lock()
	r.calls = append(r.calls, read{from: from, res: res})
	r.mu.Unlock()

	got, err := r.Store.Counts(ctx, set, res, from, until, keys)
	if err != nil {
		return nil, fmt.Errorf("reads store: %w", err)
	}

	return got, nil
}

// TestClient_FlagsBetween_clampsBeforeChoosingResolution: the period is clamped to the retention before the plan
// decides which resolution answers it.
func TestClient_FlagsBetween_clampsBeforeChoosingResolution(t *testing.T) {
	t.Parallel()

	year1 := time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC)
	week := 7 * 24 * time.Hour

	tests := []struct {
		name           string
		opts           []usage.Option
		from           time.Time
		wantFrom       time.Time
		wantNoDayBelow time.Time // no daily bucket before it is read
	}{
		{
			name:     "hourly only, from before the retention",
			opts:     []usage.Option{usage.WithHourlyRetention(week), usage.WithDailyRetention(0)},
			from:     year1,
			wantFrom: now().Truncate(time.Hour).Add(-week),
		},
		{
			name:           "hourly kept longer than daily, from before the hourly retention",
			opts:           []usage.Option{usage.WithHourlyRetention(30 * 24 * time.Hour), usage.WithDailyRetention(week)},
			from:           year1,
			wantFrom:       now().Truncate(time.Hour).Add(-30 * 24 * time.Hour),
			wantNoDayBelow: now().Truncate(24 * time.Hour).Add(-week),
		},
		{
			name:           "hourly kept longer than daily, from between the two",
			opts:           []usage.Option{usage.WithHourlyRetention(30 * 24 * time.Hour), usage.WithDailyRetention(week)},
			from:           now().Add(-20 * 24 * time.Hour),
			wantFrom:       now().Add(-20 * 24 * time.Hour).Truncate(time.Hour),
			wantNoDayBelow: now().Truncate(24 * time.Hour).Add(-week),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &reads{Store: usagetest.NewStore()}
			client := usage.New(rec, append([]usage.Option{usage.WithClock(now)}, tt.opts...)...)

			win, err := client.FlagsBetween(t.Context(), tt.from, now(), flag("a", "f"))
			require.NoError(t, err)
			assert.Equal(t, tt.wantFrom, win.Period.From)

			if tt.from.Equal(year1) {
				assert.True(t, win.Partial)
			}

			for _, call := range rec.calls {
				if call.res == usage.Day && !tt.wantNoDayBelow.IsZero() {
					assert.False(t, call.from.Before(tt.wantNoDayBelow), "a daily read from %s is past the daily retention", call.from)
				}
			}
		})
	}
}
