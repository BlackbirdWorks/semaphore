package usage_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// bucketsAsked adds up the buckets that the client asked the store for.
type bucketsAsked struct {
	usage.Store

	asked  int
	widest int // the most buckets of one call
}

func (b *bucketsAsked) Counts(
	ctx context.Context, set string, res usage.Granularity, from, until time.Time, keys []string,
) ([]usage.KeySeries, error) {
	buckets := int(until.Sub(from) / res.Step())
	b.asked += buckets
	b.widest = max(b.widest, buckets)

	got, err := b.Store.Counts(ctx, set, res, from, until, keys)
	if err != nil {
		return nil, fmt.Errorf("asked store: %w", err)
	}

	return got, nil
}

func TestClient_BoundedPeriod(t *testing.T) {
	t.Parallel()

	year1 := time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC)
	hourFrom := now().Truncate(time.Hour).Add(-usage.DefaultHourlyRetention)
	dayFrom := now().Truncate(24 * time.Hour).Add(-usage.DefaultDailyRetention)

	tests := []struct {
		wantPeriod   usage.Period
		wantErr      error
		call         func(c *usage.Client) (usage.Period, bool, error)
		name         string
		opts         []usage.Option
		wantMaxAsked int
		wantPartial  bool
	}{
		{
			name: "series of hours since year 1 is clamped to the told hourly retention",
			opts: toldDefaults(),
			call: func(c *usage.Client) (usage.Period, bool, error) {
				win, err := c.SeriesBetween(t.Context(), year1, now(), usage.Hour, flag("a", "f"))

				return win.Period, win.Partial, failed(err)
			},
			wantPeriod:   usage.Period{From: hourFrom, To: now()},
			wantMaxAsked: 170,
			wantPartial:  true,
		},
		{
			name: "series of days since year 1 is clamped to the told daily retention",
			opts: toldDefaults(),
			call: func(c *usage.Client) (usage.Period, bool, error) {
				win, err := c.SeriesBetween(t.Context(), year1, now(), usage.Day, flag("a", "f"))

				return win.Period, win.Partial, failed(err)
			},
			wantPeriod:   usage.Period{From: dayFrom, To: now().Truncate(24 * time.Hour).Add(24 * time.Hour)},
			wantMaxAsked: 731,
			wantPartial:  true,
		},
		{
			name: "totals since year 1 read few buckets when the retention is told",
			opts: toldDefaults(),
			call: func(c *usage.Client) (usage.Period, bool, error) {
				win, err := c.FlagsBetween(t.Context(), year1, now().Add(1000*time.Hour), flag("a", "f"))

				return win.Period, win.Partial, failed(err)
			},
			wantPeriod:   usage.Period{From: dayFrom, To: now().Truncate(24 * time.Hour).Add(24 * time.Hour)},
			wantMaxAsked: 800,
			wantPartial:  true,
		},
		{
			name: "no retention told: series of hours since year 1 is cut to MaxBuckets only",
			call: func(c *usage.Client) (usage.Period, bool, error) {
				win, err := c.SeriesBetween(t.Context(), year1, now(), usage.Hour, flag("a", "f"))

				return win.Period, win.Partial, failed(err)
			},
			wantPeriod:   usage.Period{From: now().Truncate(time.Hour).Add(-usage.MaxBuckets * time.Hour), To: now()},
			wantMaxAsked: usage.MaxBuckets + 1,
			wantPartial:  true,
		},
		{
			name: "no retention told: a period inside MaxBuckets is whole and not partial",
			call: func(c *usage.Client) (usage.Period, bool, error) {
				win, err := c.SeriesBetween(t.Context(), now().Add(-300*time.Hour), now(), usage.Hour, flag("a", "f"))

				return win.Period, win.Partial, failed(err)
			},
			wantPeriod:   usage.Period{From: now().Add(-300 * time.Hour), To: now()},
			wantMaxAsked: 300,
		},
		{
			name: "a period wholly in the future is empty",
			call: func(c *usage.Client) (usage.Period, bool, error) {
				win, err := c.SeriesBetween(t.Context(), now().Add(48*time.Hour), now().Add(72*time.Hour), usage.Hour,
					flag("a", "f"))

				return win.Period, win.Partial, failed(err)
			},
			wantPeriod: usage.Period{
				From: now().Truncate(time.Hour).Add(time.Hour),
				To:   now().Truncate(time.Hour).Add(time.Hour),
			},
			wantMaxAsked: 0,
			wantPartial:  true,
		},
		{
			name: "to before from is refused",
			call: func(c *usage.Client) (usage.Period, bool, error) {
				_, err := c.SeriesBetween(t.Context(), now(), year1, usage.Hour, flag("a", "f"))

				return usage.Period{}, false, failed(err)
			},
			wantErr: usage.ErrInvalidPeriod,
		},
		{
			name: "an hourly series of a whole flag set over a long period is refused",
			opts: []usage.Option{usage.WithHourlyRetention(365 * 24 * time.Hour)},
			call: func(c *usage.Client) (usage.Period, bool, error) {
				_, err := c.SeriesBetween(t.Context(), year1, now(), usage.Hour, usage.FlagSet{Name: "a"})

				return usage.Period{}, false, failed(err)
			},
			wantErr: usage.ErrPeriodTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asked := &bucketsAsked{Store: newRig().store}
			got, partial, err := tt.call(usage.New(asked, append([]usage.Option{usage.WithClock(now)}, tt.opts...)...))

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantPeriod, got)
			assert.Equal(t, tt.wantPartial, partial)
			assert.LessOrEqual(t, asked.asked, tt.wantMaxAsked)
		})
	}
}

func TestClient_Horizon(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantHorizon time.Time
		name        string
		opts        []usage.Option
	}{
		{name: "not told: unknown, the zero time"},
		{
			name:        "told the default",
			opts:        []usage.Option{usage.WithLastUsedRetention(usage.DefaultLastUsedRetention)},
			wantHorizon: now().Add(-usage.DefaultLastUsedRetention),
		},
		{
			name:        "told retention",
			opts:        []usage.Option{usage.WithLastUsedRetention(48 * time.Hour)},
			wantHorizon: now().Add(-48 * time.Hour),
		},
		{
			name: "zero retention never prunes: no horizon",
			opts: []usage.Option{usage.WithLastUsedRetention(0)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(tt.opts...)
			stale := usage.Flag{FlagSet: "a", Key: "stale"}
			rig.store.Add(stale, now().Add(-40*24*time.Hour), 1)

			horizon, err := rig.client.Horizon(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tt.wantHorizon, horizon)

			page, err := rig.client.UnusedSince(
				t.Context(),
				usage.FlagSet{Name: "a"},
				now().Add(-30*24*time.Hour),
				usage.Page{},
			)
			require.NoError(t, err)
			assert.Equal(t, tt.wantHorizon, page.Horizon)

			never, err := rig.client.NeverUsed(t.Context(), stale)
			require.NoError(t, err)
			assert.Empty(t, never, "a flag last used 40 days ago is not never used")
		})
	}
}

func TestClient_TotalsAreBatched(t *testing.T) {
	t.Parallel()

	const (
		keys    = 40
		inRange = 10 // the keys within 10,000 hours of now, the most that a call reads
	)

	inner := usagetest.NewStore()
	last := now().Truncate(time.Hour).Add(-time.Hour) // the hour before now
	want := map[usage.Flag]int64{}

	for i := range keys {
		one := flag("big", fmt.Sprintf("k%02d", i))
		inner.Add(one, last.Add(-time.Duration(i)*1000*time.Hour), int64(i+1))
		inner.Add(one, last.Add(-time.Duration(i)*1000*time.Hour+time.Minute), 1)

		if i < inRange {
			want[one] = int64(i + 2)
		}
	}

	asked := &bucketsAsked{Store: inner}
	client := usage.New(asked, usage.WithClock(now), usage.WithHourlyRetention(100*365*24*time.Hour),
		usage.WithDailyRetention(0))

	year1 := time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC)

	win, err := client.FlagsBetween(t.Context(), year1, now(), usage.FlagSet{Name: "big"})
	require.NoError(t, err)

	got := map[usage.Flag]int64{}
	for _, total := range win.Totals {
		got[total.Flag] = total.Count
	}

	assert.Equal(t, want, got)
	assert.Greater(t, asked.asked, usage.MaxBuckets/2, "the long period was read")
	assert.LessOrEqual(t, asked.widest, usage.CountsBatchBuckets, "no call holds more than one batch of buckets")
}

// TestClient_NoRetentionTold: a client that was told no retention reads what the store holds: a 100-day period gets
// every count (the store keeps 365 days of daily buckets here) and is not partial.
func TestClient_NoRetentionTold(t *testing.T) {
	t.Parallel()

	const days = 100

	inner := usagetest.NewStore()
	one := flag("a", "f")

	var want int64

	for d := 1; d <= days; d++ {
		inner.Add(one, now().Truncate(24*time.Hour).Add(-time.Duration(d)*24*time.Hour+time.Hour), int64(d))

		want += int64(d)
	}

	client := usage.New(inner, usage.WithClock(now))

	win, err := client.FlagsBetween(t.Context(), now().Add(-(days+1)*24*time.Hour), now(), one)
	require.NoError(t, err)
	require.Len(t, win.Totals, 1)
	assert.Equal(t, want, win.Totals[0].Count)
	assert.False(t, win.Partial)

	told := usage.New(inner, append(toldDefaults(), usage.WithClock(now))...)

	win, err = told.FlagsBetween(t.Context(), now().Add(-(days+1)*24*time.Hour), now(), one)
	require.NoError(t, err)
	assert.Less(t, win.Totals[0].Count, want, "a told retention clamps")
	assert.True(t, win.Partial)
}

// toldDefaults tells the client that the writer keeps the default retentions.
func toldDefaults() []usage.Option {
	return []usage.Option{
		usage.WithHourlyRetention(usage.DefaultHourlyRetention), usage.WithDailyRetention(usage.DefaultDailyRetention),
	}
}
