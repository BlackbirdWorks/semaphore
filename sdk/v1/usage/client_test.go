package usage_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
)

// nowDay is the day of the month that [now] falls on: the first argument of [at] counts days like it.
const nowDay = 16

var errBoom = errors.New("boom")

// counting counts the calls that reach the store.
type counting struct {
	usage.Store

	calls atomic.Int64
}

type rig struct {
	store  *usagetest.Store
	count  *counting
	client *usage.Client
}

func (c *counting) Counts(
	ctx context.Context, set string, res usage.Granularity, from, to time.Time, keys []string,
) ([]usage.KeySeries, error) {
	c.calls.Add(1)

	got, err := c.Store.Counts(ctx, set, res, from, to, keys)
	if err != nil {
		return nil, fmt.Errorf("counting store: %w", err)
	}

	return got, nil
}

func (c *counting) LastUsed(ctx context.Context, set string, keys []string) ([]usage.KeyLastUsed, error) {
	c.calls.Add(1)

	got, err := c.Store.LastUsed(ctx, set, keys)
	if err != nil {
		return nil, fmt.Errorf("counting store: %w", err)
	}

	return got, nil
}

func (c *counting) Scan(ctx context.Context, set string, before time.Time, page usage.Page) (usage.KeyPage, error) {
	c.calls.Add(1)

	got, err := c.Store.Scan(ctx, set, before, page)
	if err != nil {
		return usage.KeyPage{}, fmt.Errorf("counting store: %w", err)
	}

	return got, nil
}

// now is the clock of every test and the one instant the others derive from: a day after the static instant of the
// tests (clocktest.Instant), so that it is noon, with a whole day behind it.
func now() time.Time { return clocktest.Instant().Add(24 * time.Hour) }

// at is the instant on the given day of the month (nowDay is the day of now), hour and minute, in UTC.
func at(day, hour, minute int) time.Time {
	midnight := now().Truncate(24 * time.Hour)

	return midnight.Add(time.Duration(day-nowDay)*24*time.Hour + time.Duration(hour)*time.Hour +
		time.Duration(minute)*time.Minute)
}

func newRig(opts ...usage.Option) rig {
	backend := usagetest.NewStore()
	count := &counting{Store: backend}

	backend.Add(usage.Flag{FlagSet: "a", Key: "f"}, at(15, 9, 5), 5)
	backend.Add(usage.Flag{FlagSet: "a", Key: "f"}, at(15, 10, 0), 2)
	backend.Add(usage.Flag{FlagSet: "a", Key: "g"}, at(14, 3, 0), 3)
	backend.Add(usage.Flag{FlagSet: "a", Key: "f"}, at(16, 2, 0), 4)
	backend.Add(usage.Flag{FlagSet: "b", Key: "x"}, at(16, 1, 0), 8)

	all := append([]usage.Option{usage.WithClock(now)}, opts...)

	return rig{store: backend, count: count, client: usage.New(count, all...)}
}

// failed passes the error of a call under test on, wrapped, so that a table of calls can return it.
func failed(err error) error {
	if err != nil {
		return fmt.Errorf("call: %w", err)
	}

	return nil
}

func flag(set, key string) usage.Flag { return usage.Flag{FlagSet: set, Key: key} }

func totalsOf(got []usage.FlagTotal) map[usage.Flag]int64 {
	out := map[usage.Flag]int64{}
	for _, total := range got {
		out[total.Flag] += total.Count
	}

	return out
}

func TestClient_Total(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		from      time.Time
		wantFrom  time.Time
		name      string
		flag      usage.Flag
		wantCount int64
	}{
		{name: "one flag", flag: flag("a", "f"), from: at(15, 0, 0), wantCount: 11, wantFrom: at(15, 0, 0)},
		{name: "first bucket whole", flag: flag("a", "f"), from: at(15, 9, 30), wantCount: 11, wantFrom: at(15, 9, 0)},
		{name: "no data is zero", flag: flag("a", "nope"), from: at(15, 0, 0), wantFrom: at(15, 0, 0)},
		{name: "future from", flag: flag("a", "f"), from: at(17, 0, 0), wantErr: usage.ErrInvalidPeriod},
		{name: "empty key", flag: flag("a", ""), from: at(15, 0, 0), wantErr: usage.ErrEmptyKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newRig().client.Total(t.Context(), tt.from, tt.flag)
			require.ErrorIs(t, err, tt.wantErr)

			if tt.wantErr != nil {
				assert.Equal(t, usage.FlagTotal{}, got)

				return
			}

			want := usage.FlagTotal{Flag: tt.flag, Count: tt.wantCount, From: tt.wantFrom, To: at(16, 12, 0)}
			assert.Equal(t, want, got)
		})
	}
}

func TestClient_FlagsFrom(t *testing.T) {
	t.Parallel()

	t.Run("order, duplicates and zero for a flag without data", func(t *testing.T) {
		t.Parallel()

		r := newRig()

		got, err := r.client.FlagsFrom(t.Context(), at(15, 0, 0),
			flag("a", "g"), flag("a", "f"), flag("b", "x"), flag("a", "nope"), flag("a", "f"))
		require.NoError(t, err)
		require.Len(t, got, 5)

		order := []usage.Flag{flag("a", "g"), flag("a", "f"), flag("b", "x"), flag("a", "nope"), flag("a", "f")}
		counts := []int64{0, 11, 8, 0, 11}

		for i, total := range got {
			assert.Equal(t, order[i], total.Flag)
			assert.Equal(t, counts[i], total.Count)
			assert.Equal(t, at(15, 0, 0), total.From)
			assert.Equal(t, at(16, 12, 0), total.To)
		}
	})

	t.Run("the first bucket counts whole and the period says so", func(t *testing.T) {
		t.Parallel()

		got, err := newRig().client.FlagsFrom(t.Context(), at(15, 9, 30), flag("a", "f"))
		require.NoError(t, err)
		assert.Equal(t, int64(11), got[0].Count, "the 09:00 hour holds a use at 09:05")
		assert.Equal(t, at(15, 9, 0), got[0].From)
	})

	t.Run("from in the future is an invalid period", func(t *testing.T) {
		t.Parallel()

		_, err := newRig().client.FlagsFrom(t.Context(), at(17, 0, 0), flag("a", "f"))
		require.ErrorIs(t, err, usage.ErrInvalidPeriod)
	})
}

func TestClient_Selectors(t *testing.T) {
	t.Parallel()

	from := at(14, 0, 0)

	t.Run("a flag set alone gives every flag with data, sorted", func(t *testing.T) {
		t.Parallel()

		got, err := newRig().client.FlagsFrom(t.Context(), from, usage.FlagSet{Name: "a"})
		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, flag("a", "f"), got[0].Flag)
		assert.Equal(t, int64(11), got[0].Count)
		assert.Equal(t, flag("a", "g"), got[1].Flag)
		assert.Equal(t, int64(3), got[1].Count)
	})

	t.Run("a flag set without data is empty without an error", func(t *testing.T) {
		t.Parallel()

		got, err := newRig().client.FlagsFrom(t.Context(), from, usage.FlagSet{Name: "empty"})
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("mixed selectors keep their order and are not de-duplicated", func(t *testing.T) {
		t.Parallel()

		r := newRig()

		sel := []usage.Selector{flag("a", "g"), usage.FlagSet{Name: "b"}, usage.FlagSet{Name: "a"}}
		got, err := r.client.FlagsFrom(t.Context(), from, sel...)
		require.NoError(t, err)

		keys := make([]usage.Flag, len(got))
		for i, total := range got {
			keys[i] = total.Flag
		}

		assert.Equal(t, []usage.Flag{flag("a", "g"), flag("b", "x"), flag("a", "f"), flag("a", "g")}, keys)
		assert.Equal(t, int64(3), got[0].Count)
		assert.Equal(t, int64(3), got[3].Count)
	})

	t.Run("a set and its explicit flags share one fetch", func(t *testing.T) {
		t.Parallel()

		r := newRig(usage.WithHourlyRetention(0)) // daily only: one segment per set

		_, err := r.client.FlagsFrom(t.Context(), from, flag("a", "f"), usage.FlagSet{Name: "a"}, flag("b", "x"))
		require.NoError(t, err)
		assert.Equal(t, int64(2), r.count.calls.Load())
	})

	t.Run("last use and series take sets too", func(t *testing.T) {
		t.Parallel()

		r := newRig()

		last, err := r.client.LastUsed(t.Context(), usage.FlagSet{Name: "a"}, flag("b", "ghost"))
		require.NoError(t, err)
		require.Len(t, last, 3)
		assert.Equal(t, usage.FlagLastUsed{Flag: flag("a", "f"), At: at(16, 2, 0), Seen: true}, last[0])
		assert.Equal(t, flag("a", "g"), last[1].Flag)
		assert.Equal(t, usage.FlagLastUsed{Flag: flag("b", "ghost")}, last[2])

		series, err := r.client.FlagsDaily(t.Context(), usage.FlagSet{Name: "b"})
		require.NoError(t, err)
		require.Len(t, series, 1)
		assert.Equal(t, flag("b", "x"), series[0].Flag)
	})
}

func TestClient_ZeroSelectors(t *testing.T) {
	t.Parallel()

	r := newRig()
	ctx := t.Context()

	totals, err := r.client.FlagsFrom(ctx, at(15, 0, 0))
	require.NoError(t, err)
	assert.Empty(t, totals)

	hourly, err := r.client.FlagsHourly(ctx)
	require.NoError(t, err)
	assert.Empty(t, hourly)

	daily, err := r.client.FlagsDaily(ctx)
	require.NoError(t, err)
	assert.Empty(t, daily)

	win, err := r.client.FlagsBetween(ctx, at(15, 0, 0), at(16, 0, 0))
	require.NoError(t, err)
	assert.Empty(t, win.Totals)

	sw, err := r.client.SeriesBetween(ctx, at(15, 0, 0), at(16, 0, 0), usage.Hour)
	require.NoError(t, err)
	assert.Empty(t, sw.Series)

	last, err := r.client.LastUsed(ctx)
	require.NoError(t, err)
	assert.Empty(t, last)

	never, err := r.client.NeverUsed(ctx)
	require.NoError(t, err)
	assert.Empty(t, never)

	assert.Zero(t, r.count.calls.Load(), "no selector, no store call")
}

func TestClient_Grouping(t *testing.T) {
	t.Parallel()

	sel := []usage.Selector{flag("a", "f"), flag("b", "x"), flag("a", "g"), usage.FlagSet{Name: "c"}, flag("b", "y")}

	calls := map[string]func(r rig) error{
		"hourly": func(r rig) error {
			_, err := r.client.FlagsHourly(t.Context(), sel...)

			return failed(err)
		},
		"daily": func(r rig) error {
			_, err := r.client.FlagsDaily(t.Context(), sel...)

			return failed(err)
		},
		"last": func(r rig) error {
			_, err := r.client.LastUsed(t.Context(), sel...)

			return failed(err)
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			r := newRig()
			require.NoError(t, call(r))
			assert.Equal(t, int64(3), r.count.calls.Load(), "one store call per flag set")
		})
	}
}

func TestClient_SeriesAndRetention(t *testing.T) {
	t.Parallel()

	t.Run("hourly covers the retention up to the current hour, zero-filled", func(t *testing.T) {
		t.Parallel()

		got, err := newRig().client.FlagsHourly(t.Context(), flag("a", "f"))
		require.NoError(t, err)
		require.Len(t, got, 1)

		buckets := got[0].Buckets
		assert.Equal(t, at(9, 12, 0), buckets[0].Start, "168 h before now")
		assert.Equal(t, at(16, 12, 0), buckets[len(buckets)-1].Start)

		var sum int64

		for _, bucket := range buckets {
			sum += bucket.Count
		}

		assert.Equal(t, int64(11), sum)
	})

	t.Run("daily covers the told retention", func(t *testing.T) {
		t.Parallel()

		got, err := newRig(usage.WithDailyRetention(72*time.Hour)).client.FlagsDaily(t.Context(), flag("a", "g"))
		require.NoError(t, err)
		require.Len(t, got[0].Buckets, 4)
		assert.Equal(t, at(13, 0, 0), got[0].Buckets[0].Start)
		assert.Equal(t, int64(3), got[0].Buckets[1].Count)
	})

	t.Run("a kind that is off is unavailable", func(t *testing.T) {
		t.Parallel()

		r := newRig(usage.WithHourlyRetention(0), usage.WithDailyRetention(0))

		_, err := r.client.FlagsHourly(t.Context(), flag("a", "f"))
		require.ErrorIs(t, err, usage.ErrResolutionUnavailable)

		_, err = r.client.FlagsDaily(t.Context(), flag("a", "f"))
		require.ErrorIs(t, err, usage.ErrResolutionUnavailable)

		_, err = r.client.FlagsFrom(t.Context(), at(15, 0, 0), flag("a", "f"))
		require.ErrorIs(t, err, usage.ErrResolutionUnavailable)
	})

	t.Run("a bad granularity and period are refused", func(t *testing.T) {
		t.Parallel()

		r := newRig()

		_, err := r.client.SeriesBetween(t.Context(), at(15, 0, 0), at(16, 0, 0), usage.Granularity(9), flag("a", "f"))
		require.ErrorIs(t, err, usage.ErrInvalidGranularity)

		_, err = r.client.SeriesBetween(t.Context(), at(16, 0, 0), at(15, 0, 0), usage.Hour, flag("a", "f"))
		require.ErrorIs(t, err, usage.ErrInvalidPeriod)

		_, err = store.ParseGranularity("week")
		require.ErrorIs(t, err, usage.ErrInvalidGranularity)

		for _, name := range []string{"hour", "day"} {
			gran, parseErr := store.ParseGranularity(name)
			require.NoError(t, parseErr)
			assert.Equal(t, name, gran.String())
		}

		assert.Equal(t, "granularity(7)", usage.Granularity(7).String())
	})
}

func TestClient_BucketChoice(t *testing.T) {
	t.Parallel()

	// now is noon on nowDay; with 48 h of hourly retention an hour ends expired at or before noon two days earlier.
	rows := []struct {
		from, to time.Time
		name     string
		gran     usage.Granularity
		want     int64
		mixed    bool
		partial  bool
	}{
		{name: "inside the hourly retention", from: at(15, 9, 30), to: at(15, 11, 0), gran: usage.Hour, want: 7},
		{
			name: "whole days in the middle come from daily buckets", from: at(14, 13, 0), to: at(16, 6, 0),
			gran: usage.Hour, mixed: true, want: 11,
		},
		{
			name: "first hour expired: daily buckets answer", from: at(14, 11, 30), to: at(15, 0, 0),
			gran: usage.Day, want: 3,
		},
		{name: "just inside the boundary", from: at(14, 12, 0), to: at(14, 13, 0), gran: usage.Hour},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			r := newRig(usage.WithHourlyRetention(48*time.Hour), usage.WithDailyRetention(720*time.Hour))

			win, err := r.client.FlagsBetween(t.Context(), row.from, row.to, flag("a", "f"), flag("a", "g"))
			require.NoError(t, err)
			assert.Equal(t, row.gran, win.Granularity)
			assert.Equal(t, row.mixed, win.Mixed)
			assert.Equal(t, row.partial, win.Partial)
			assert.Equal(t, row.want, totalsOf(win.Totals)[flag("a", "f")]+totalsOf(win.Totals)[flag("a", "g")])
		})
	}

	t.Run("mixed reads edges from hours and the middle from days: three calls per set", func(t *testing.T) {
		t.Parallel()

		r := newRig()

		win, err := r.client.FlagsBetween(t.Context(), at(14, 22, 0), at(16, 6, 0), flag("a", "f"))
		require.NoError(t, err)
		assert.Equal(t, usage.Hour, win.Granularity)
		assert.True(t, win.Mixed)
		assert.Equal(t, int64(3), r.count.calls.Load())
		assert.Equal(t, at(14, 22, 0), win.Period.From)
		assert.Equal(t, at(16, 6, 0), win.Period.To)
	})

	t.Run("a period of whole days and no hourly edges is daily", func(t *testing.T) {
		t.Parallel()

		win, err := newRig().client.FlagsBetween(t.Context(), at(14, 0, 0), at(16, 0, 0), flag("a", "g"))
		require.NoError(t, err)
		assert.Equal(t, usage.Day, win.Granularity)
		assert.False(t, win.Mixed)
		assert.Equal(t, int64(3), win.Totals[0].Count)
	})
}

func TestClient_Validation(t *testing.T) {
	t.Parallel()

	rows := []struct {
		call func(c *usage.Client) error
		want error
		name string
	}{
		{func(c *usage.Client) error {
			_, err := c.FlagsFrom(t.Context(), at(15, 0, 0), flag("", "k"))

			return failed(err)
		}, usage.ErrEmptyFlagSet, "flag without set"},
		{func(c *usage.Client) error {
			_, err := c.FlagsFrom(t.Context(), at(15, 0, 0), flag("s", ""))

			return failed(err)
		}, usage.ErrEmptyKey, "flag without key"},
		{func(c *usage.Client) error {
			_, err := c.FlagsHourly(t.Context(), usage.FlagSet{})

			return failed(err)
		}, usage.ErrEmptyFlagSet, "empty set selector"},
		{func(c *usage.Client) error {
			_, err := c.LastUsed(t.Context(), flag("", "k"))

			return failed(err)
		}, usage.ErrEmptyFlagSet, "last used"},
		{func(c *usage.Client) error {
			_, err := c.NeverUsed(t.Context(), flag("s", ""))

			return failed(err)
		}, usage.ErrEmptyKey, "never used"},
		{func(c *usage.Client) error {
			_, err := c.UnusedSince(t.Context(), usage.FlagSet{}, at(15, 0, 0), usage.Page{})

			return failed(err)
		}, usage.ErrEmptyFlagSet, "unused set"},
		{func(c *usage.Client) error {
			_, err := c.UnusedSince(t.Context(), usage.FlagSet{Name: "s"}, at(15, 0, 0), usage.Page{Limit: -1})

			return failed(err)
		}, usage.ErrInvalidPage, "negative limit"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			r := newRig()
			require.ErrorIs(t, row.call(r.client), row.want)
			assert.Zero(t, r.count.calls.Load(), "a bad question reaches no store")
		})
	}
}

func TestClient_StoreErrorAndContext(t *testing.T) {
	t.Parallel()

	calls := map[string]func(c *usage.Client, ctx context.Context) error{
		"from": func(c *usage.Client, ctx context.Context) error {
			_, err := c.FlagsFrom(ctx, at(15, 0, 0), flag("a", "f"))

			return failed(err)
		},
		"hourly": func(c *usage.Client, ctx context.Context) error {
			_, err := c.FlagsHourly(ctx, flag("a", "f"))

			return failed(err)
		},
		"last": func(c *usage.Client, ctx context.Context) error {
			_, err := c.LastUsed(ctx, flag("a", "f"))

			return failed(err)
		},
		"unused": func(c *usage.Client, ctx context.Context) error {
			_, err := c.UnusedSince(ctx, usage.FlagSet{Name: "a"}, at(16, 0, 0), usage.Page{})

			return failed(err)
		},
		"never": func(c *usage.Client, ctx context.Context) error {
			_, err := c.NeverUsed(ctx, flag("a", "f"))

			return failed(err)
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			r := newRig()
			r.store.FailWith(errBoom)

			err := call(r.client, t.Context())
			require.ErrorIs(t, err, usage.ErrStore)
			require.ErrorIs(t, err, errBoom)

			r.store.FailWith(nil)

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			require.ErrorIs(t, call(r.client, ctx), context.Canceled)
		})
	}
}

func TestClient_Unused(t *testing.T) {
	t.Parallel()

	r := newRig()

	page, err := r.client.UnusedSince(t.Context(), usage.FlagSet{Name: "a"}, at(16, 0, 0), usage.Page{})
	require.NoError(t, err)
	require.Len(t, page.Flags, 1)
	assert.Equal(t, usage.FlagLastUsed{Flag: flag("a", "g"), At: at(14, 3, 0), Seen: true}, page.Flags[0])
	assert.Empty(t, page.Next)

	page, err = r.client.UnusedSince(t.Context(), usage.FlagSet{Name: "a"}, at(17, 0, 0), usage.Page{Limit: 1})
	require.NoError(t, err)
	require.Len(t, page.Flags, 1)
	assert.NotEmpty(t, page.Next)

	_, err = r.client.UnusedSince(t.Context(), usage.FlagSet{Name: "a"}, at(17, 0, 0), usage.Page{Cursor: "%%%"})
	require.ErrorIs(t, err, usage.ErrInvalidPage)
	require.NotErrorIs(t, err, usage.ErrStore, "a bad cursor is the caller's, not a store failure")

	next := usage.Page{Cursor: page.Next, Limit: 1}

	page, err = r.client.UnusedSince(t.Context(), usage.FlagSet{Name: "a"}, at(17, 0, 0), next)
	require.NoError(t, err)
	assert.Equal(t, "f", page.Flags[0].Flag.Key)
	assert.Empty(t, page.Next)
}

func TestClient_NeverUsed(t *testing.T) {
	t.Parallel()

	known := []usage.Flag{flag("a", "f"), flag("a", "new"), flag("b", "x"), flag("b", "new2"), flag("a", "new")}

	got, err := newRig().client.NeverUsed(t.Context(), known...)
	require.NoError(t, err)
	assert.Equal(t, []usage.Flag{flag("a", "new"), flag("b", "new2"), flag("a", "new")}, got)
}

func TestClient_ConcurrentUse(t *testing.T) {
	t.Parallel()

	r := newRig()

	var wg sync.WaitGroup

	for range 64 {
		wg.Go(func() {
			got, err := r.client.FlagsFrom(t.Context(), at(15, 0, 0), flag("a", "f"), usage.FlagSet{Name: "b"})
			if assert.NoError(t, err) {
				assert.Equal(t, int64(11), got[0].Count)
			}

			_, err = r.client.LastUsed(t.Context(), usage.FlagSet{Name: "a"})
			assert.NoError(t, err)
		})
	}

	wg.Wait()
}

func TestNew_NilStore(t *testing.T) {
	t.Parallel()

	nilClient := usage.New(nil)

	_, err := nilClient.FlagsHourly(t.Context(), flag("a", "f"))
	require.Error(t, err)

	_, err = nilClient.LastUsed(t.Context(), flag("a", "f"))
	require.Error(t, err)

	_, err = nilClient.UnusedSince(t.Context(), usage.FlagSet{Name: "a"}, now(), usage.Page{})
	require.Error(t, err)
}
