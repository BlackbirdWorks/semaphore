package usage_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

const (
	hourly = valkeyexporter.DefaultHourlyRetention
	daily  = valkeyexporter.DefaultDailyRetention
)

// clockNow is the instant of the writer and of the reader: far from the machine clock, so no key expires.
func clockNow() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

func at(day, hour, minute int) time.Time {
	return time.Date(2099, 6, day, hour, minute, 0, 0, time.UTC)
}

// env is a server that the tests write to with the real exporter and read from with the reader.
type env struct {
	dial   func() (valkey.Client, error)
	prefix string
}

func (e env) reader(t *testing.T, opts ...usage.Option) *usage.Reader {
	t.Helper()

	client, err := e.dial()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	reader, err := usage.New(
		client,
		append([]usage.Option{usage.WithKeyPrefix(e.prefix), usage.WithClock(clockNow)}, opts...)...)
	require.NoError(t, err)

	return reader
}

// write sends the records through the real exporter.
func (e env) write(t *testing.T, hourlyKeep time.Duration, records ...*exporter.UsageEvent) {
	t.Helper()

	exp := &valkeyexporter.Exporter{
		Dial: e.dial, KeyPrefix: e.prefix, HourlyRetention: hourlyKeep, DailyRetention: daily, Now: clockNow,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	events := make([]exporter.ExportableEvent, len(records))
	for i, rec := range records {
		events[i] = rec
	}

	require.NoError(t, exp.Export(t.Context(), events))
}

func rec(set, flag string, count int64, used time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(set, flag, count, used, used.Add(-time.Minute), used)
}

// standard is the data of most tests.
func standard() []*exporter.UsageEvent {
	return []*exporter.UsageEvent{
		rec("tenant", "f", 5, at(14, 23, 30)),
		rec("tenant", "f", 7, at(15, 0, 10)),
		rec("tenant", "f", 11, at(15, 14, 5)),
		rec("tenant", "f", 13, at(16, 2, 0)),
		rec("tenant", "g", 3, at(15, 9, 0)),
		rec("other", "f", 100, at(15, 9, 0)),
	}
}

// envMaker makes a fresh isolated environment for a test.
type envMaker func(t *testing.T) env

func fakeEnv(t *testing.T) env {
	t.Helper()

	store := valkeyfake.Start(t, clockNow)

	return env{
		dial: func() (valkey.Client, error) {
			return valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			})
		},
		prefix: prefixOf(t),
	}
}

func prefixOf(t *testing.T) string {
	t.Helper()

	return "u:" + strings.NewReplacer("/", "-", "{", "(", "}", ")").Replace(t.Name())
}

func TestReader_Total(t *testing.T) {
	t.Parallel()

	runTotal(t, fakeEnv)
}

func runTotal(t *testing.T, maker envMaker) {
	t.Helper()

	tests := []struct {
		from, to   time.Time
		wantFrom   time.Time
		wantTo     time.Time
		name       string
		wantRes    usage.Resolution
		opts       []usage.Option
		hourlyKeep time.Duration
		wantTotal  int64
		wantPart   bool
	}{
		{
			name: "whole day from the daily bucket", from: at(15, 0, 0), to: at(16, 0, 0), hourlyKeep: hourly,
			wantTotal: 18, wantFrom: at(15, 0, 0), wantTo: at(16, 0, 0), wantRes: usage.ResolutionDay,
		},
		{
			name:       "unaligned bounds round outward to hours",
			from:       at(14, 23, 30),
			to:         at(16, 0, 30),
			hourlyKeep: hourly,
			wantTotal:  23,
			wantFrom:   at(14, 23, 0),
			wantTo:     at(16, 1, 0),
			wantRes:    usage.ResolutionMixed,
		},
		{
			name: "hours only inside one day", from: at(15, 13, 0), to: at(15, 15, 0), hourlyKeep: hourly,
			wantTotal: 11, wantFrom: at(15, 13, 0), wantTo: at(15, 15, 0), wantRes: usage.ResolutionHour,
		},
		{
			name: "one hour without use", from: at(15, 1, 0), to: at(15, 2, 0), hourlyKeep: hourly,
			wantTotal: 0, wantFrom: at(15, 1, 0), wantTo: at(15, 2, 0), wantRes: usage.ResolutionHour,
		},
		{
			name: "to excluded", from: at(15, 0, 0), to: at(15, 14, 0), hourlyKeep: hourly,
			wantTotal: 7, wantFrom: at(15, 0, 0), wantTo: at(15, 14, 0), wantRes: usage.ResolutionHour,
		},
		{
			name: "other zone same instants", from: at(15, 0, 0).In(time.FixedZone("IST", 5*3600+1800)),
			to: at(16, 0, 0).In(time.FixedZone("IST", 5*3600+1800)), hourlyKeep: hourly,
			wantTotal: 18, wantFrom: at(15, 0, 0), wantTo: at(16, 0, 0), wantRes: usage.ResolutionDay,
		},
		{
			name:       "machine zone same instants",
			from:       time.Unix(at(15, 0, 0).Unix(), 0),
			to:         time.Unix(at(16, 0, 0).Unix(), 0),
			hourlyKeep: hourly,
			wantTotal:  18,
			wantFrom:   at(15, 0, 0),
			wantTo:     at(16, 0, 0),
			wantRes:    usage.ResolutionDay,
		},
		{
			name: "hourly off rounds to days", from: at(14, 23, 30), to: at(16, 0, 30), hourlyKeep: 0,
			opts:      []usage.Option{usage.WithHourlyRetention(0)},
			wantTotal: 36, wantFrom: at(14, 0, 0), wantTo: at(17, 0, 0), wantRes: usage.ResolutionDay,
		},
		{
			name:       "hourly retention crossed rounds to days",
			from:       at(14, 23, 30),
			to:         at(16, 0, 30),
			hourlyKeep: hourly,
			opts: []usage.Option{
				usage.WithHourlyRetention(hourly),
				usage.WithDailyRetention(daily),
				usage.WithClock(func() time.Time { return at(30, 0, 0) }),
			},
			wantTotal: 36,
			wantFrom:  at(14, 0, 0),
			wantTo:    at(17, 0, 0),
			wantRes:   usage.ResolutionDay,
		},
		{
			name:       "daily retention crossed is partial",
			from:       at(15, 0, 0),
			to:         at(16, 0, 0),
			hourlyKeep: hourly,
			opts: []usage.Option{
				usage.WithDailyRetention(time.Hour),
				usage.WithClock(func() time.Time { return at(30, 0, 0) }),
			},
			wantTotal: 18,
			wantFrom:  at(15, 0, 0),
			wantTo:    at(16, 0, 0),
			wantRes:   usage.ResolutionDay,
			wantPart:  true,
		},
	}

	for idx := range tests {
		tt := &tests[idx]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fix := maker(t)
			fix.write(t, tt.hourlyKeep, standard()...)

			total, res, err := fix.reader(t, tt.opts...).Total(t.Context(), "tenant", "f", tt.from, tt.to)
			require.NoError(t, err)
			assert.Equal(t, tt.wantTotal, total)
			assert.Equal(t, usage.Period{From: tt.wantFrom, To: tt.wantTo}, res.Period)
			assert.Equal(t, tt.wantRes, res.Resolution)
			assert.Equal(t, tt.wantPart, res.Partial)
		})
	}
}

func TestReader_Totals(t *testing.T) {
	t.Parallel()

	runTotals(t, fakeEnv)
}

func runTotals(t *testing.T, maker envMaker) {
	t.Helper()

	tests := []struct {
		name string
		want map[string]int64
		keys []string
	}{
		{
			name: "many flags with an unused one",
			keys: []string{"f", "g", "h"},
			want: map[string]int64{"f": 18, "g": 3, "h": 0},
		},
		{name: "duplicate keys count once", keys: []string{"g", "g"}, want: map[string]int64{"g": 3}},
		{name: "every flag seen", keys: nil, want: map[string]int64{"f": 18, "g": 3}},
		{name: "empty list is every flag", keys: []string{}, want: map[string]int64{"f": 18, "g": 3}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fix := maker(t)
			fix.write(t, hourly, standard()...)

			res, err := fix.reader(t).Totals(t.Context(), "tenant", tt.keys, at(15, 0, 0), at(16, 0, 0))
			require.NoError(t, err)
			assert.Equal(t, tt.want, res.Counts)
		})
	}
}

func TestReader_Series(t *testing.T) {
	t.Parallel()

	runSeries(t, fakeEnv)
}

func points(start time.Time, step time.Duration, counts ...int64) []usage.Point {
	out := make([]usage.Point, len(counts))
	for i, count := range counts {
		out[i] = usage.Point{Start: start.Add(time.Duration(i) * step), Count: count}
	}

	return out
}

func runSeries(t *testing.T, maker envMaker) {
	t.Helper()

	tests := []struct {
		from, to time.Time
		wantFrom time.Time
		want     map[string][]usage.Point
		name     string
		keys     []string
		g        usage.Granularity
	}{
		{
			name: "hours zero filled",
			keys: []string{"f", "h"},
			from: at(15, 13, 0),
			to:   at(15, 16, 0),
			g:    usage.Hour,
			want: map[string][]usage.Point{
				"f": points(at(15, 13, 0), time.Hour, 0, 11, 0),
				"h": points(at(15, 13, 0), time.Hour, 0, 0, 0),
			},
			wantFrom: at(15, 13, 0),
		},
		{
			name: "days", keys: []string{"f"}, from: at(14, 5, 0), to: at(16, 5, 0), g: usage.Day,
			want:     map[string][]usage.Point{"f": points(at(14, 0, 0), 24*time.Hour, 5, 18, 13)},
			wantFrom: at(14, 0, 0),
		},
		{
			name: "whole set", keys: nil, from: at(15, 8, 0), to: at(15, 10, 0), g: usage.Hour,
			want: map[string][]usage.Point{"g": points(at(15, 8, 0), time.Hour, 0, 3)}, wantFrom: at(15, 8, 0),
		},
	}

	for idx := range tests {
		tt := &tests[idx]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fix := maker(t)
			fix.write(t, hourly, standard()...)

			res, err := fix.reader(t).Series(t.Context(), "tenant", tt.keys, tt.from, tt.to, tt.g)
			require.NoError(t, err)
			assert.Equal(t, tt.want, res.Series)
			assert.Equal(t, tt.wantFrom, res.Period.From)
			assert.Equal(t, tt.g, res.Granularity)
		})
	}
}

func TestReader_LastUsed(t *testing.T) {
	t.Parallel()

	runLast(t, fakeEnv)
}

func runLast(t *testing.T, maker envMaker) {
	t.Helper()

	fix := maker(t)
	fix.write(t, hourly, standard()...)
	reader := fix.reader(t)

	got, err := reader.LastUsed(t.Context(), "tenant", []string{"f", "g", "x"})
	require.NoError(t, err)
	assert.Equal(t, map[string]time.Time{"f": at(16, 2, 0), "g": at(15, 9, 0)}, got)

	all, err := reader.LastUsed(t.Context(), "tenant", nil)
	require.NoError(t, err)
	assert.Equal(t, got, all)

	page, err := reader.UnusedSince(t.Context(), "tenant", at(16, 0, 0), 0, 10)
	require.NoError(t, err)
	assert.Equal(t, usage.Unused{Flags: []usage.FlagLast{{Flag: "g", LastUsed: at(15, 9, 0)}}}, page)

	first, err := reader.UnusedSince(t.Context(), "tenant", at(17, 0, 0), 0, 1)
	require.NoError(t, err)
	assert.Equal(t, usage.Unused{Flags: []usage.FlagLast{{Flag: "g", LastUsed: at(15, 9, 0)}}, Next: 1}, first)

	second, err := reader.UnusedSince(t.Context(), "tenant", at(17, 0, 0), first.Next, 1)
	require.NoError(t, err)
	assert.Equal(t, usage.Unused{Flags: []usage.FlagLast{{Flag: "f", LastUsed: at(16, 2, 0)}}}, second)

	never, err := reader.NeverUsed(t.Context(), "tenant", []string{"f", "g", "z", "y"})
	require.NoError(t, err)
	assert.Equal(t, []string{"y", "z"}, never)
}

func TestReader_OddNames(t *testing.T) {
	t.Parallel()

	runOdd(t, fakeEnv)
}

func runOdd(t *testing.T, maker envMaker) {
	t.Helper()

	names := []string{"with space", "a:b", "{brace}", "100%", "ünï-é", "", "}x"}

	for _, set := range names {
		t.Run("set "+set, func(t *testing.T) {
			t.Parallel()

			fix := maker(t)
			fix.write(
				t,
				hourly,
				rec(
					set,
					"flag one",
					2,
					at(15, 3, 0),
				),
				rec(set, "{f}:x", 3, at(15, 3, 0)),
				rec(set+"-other", "flag one", 50, at(15, 3, 0)),
			)

			res, err := fix.reader(t).Totals(t.Context(), set, nil, at(15, 0, 0), at(16, 0, 0))
			require.NoError(t, err)
			assert.Equal(t, map[string]int64{"flag one": 2, "{f}:x": 3}, res.Counts)

			last, err := fix.reader(t).LastUsed(t.Context(), set, nil)
			require.NoError(t, err)
			assert.Equal(t, map[string]time.Time{"flag one": at(15, 3, 0), "{f}:x": at(15, 3, 0)}, last)
		})
	}
}

func TestReader_Absent(t *testing.T) {
	t.Parallel()

	fix := fakeEnv(t)
	reader := fix.reader(t)

	res, err := reader.Totals(t.Context(), "nothing", nil, at(15, 0, 0), at(16, 0, 0))
	require.NoError(t, err)
	assert.Empty(t, res.Counts)

	total, _, err := reader.Total(t.Context(), "nothing", "f", at(15, 0, 0), at(16, 0, 0))
	require.NoError(t, err)
	assert.Zero(t, total)

	last, err := reader.LastUsed(t.Context(), "nothing", nil)
	require.NoError(t, err)
	assert.Empty(t, last)

	page, err := reader.UnusedSince(t.Context(), "nothing", at(16, 0, 0), 0, 0)
	require.NoError(t, err)
	assert.Equal(t, usage.Unused{}, page)
}

func TestReader_BigSet(t *testing.T) {
	t.Parallel()

	runBig(t, fakeEnv, 5000)
}

func runBig(t *testing.T, maker envMaker, flags int) {
	t.Helper()

	fix := maker(t)
	records := make([]*exporter.UsageEvent, 0, flags)
	want := make(map[string]int64, flags)

	for i := range flags {
		flag := "flag-" + strconv.Itoa(i)
		records = append(records, rec("big", flag, int64(i+1), at(15, 3, 0)))
		want[flag] = int64(i + 1)
	}

	fix.write(t, hourly, records...)
	reader := fix.reader(t)

	res, err := reader.Totals(t.Context(), "big", nil, at(15, 0, 0), at(16, 0, 0))
	require.NoError(t, err)
	assert.Equal(t, want, res.Counts)

	named := make([]string, 0, flags)
	for flag := range want {
		named = append(named, flag)
	}

	res, err = reader.Totals(t.Context(), "big", named, at(15, 0, 0), at(16, 0, 0))
	require.NoError(t, err)
	assert.Equal(t, want, res.Counts)

	last, err := reader.LastUsed(t.Context(), "big", nil)
	require.NoError(t, err)
	assert.Len(t, last, flags)
}

func TestReader_Errors(t *testing.T) {
	t.Parallel()

	fix := fakeEnv(t)

	tests := []struct {
		call func(r *usage.Reader) error
		name string
		want error
		opts []usage.Option
	}{
		{name: "from equals to", call: func(r *usage.Reader) error {
			_, _, err := r.Total(context.Background(), "s", "f", at(15, 0, 0), at(15, 0, 0))

			return fmt.Errorf("call: %w", err)
		}, want: usage.ErrInvalidPeriod},
		{name: "from after to", call: func(r *usage.Reader) error {
			_, err := r.Totals(context.Background(), "s", nil, at(16, 0, 0), at(15, 0, 0))

			return fmt.Errorf("call: %w", err)
		}, want: usage.ErrInvalidPeriod},
		{name: "series from after to", call: func(r *usage.Reader) error {
			_, err := r.Series(context.Background(), "s", nil, at(16, 0, 0), at(15, 0, 0), usage.Hour)

			return fmt.Errorf("call: %w", err)
		}, want: usage.ErrInvalidPeriod},
		{name: "unknown granularity", call: func(r *usage.Reader) error {
			_, err := r.Series(context.Background(), "s", nil, at(15, 0, 0), at(16, 0, 0), 0)

			return fmt.Errorf("call: %w", err)
		}, want: usage.ErrInvalidGranularity},
		{
			name: "hourly series with hourly off", opts: []usage.Option{usage.WithHourlyRetention(0)},
			call: func(r *usage.Reader) error {
				_, err := r.Series(context.Background(), "s", nil, at(15, 0, 0), at(16, 0, 0), usage.Hour)

				return fmt.Errorf("call: %w", err)
			},
			want: usage.ErrResolutionUnavailable,
		},
		{
			name: "daily series with daily off", opts: []usage.Option{usage.WithDailyRetention(0)},
			call: func(r *usage.Reader) error {
				_, err := r.Series(context.Background(), "s", nil, at(15, 0, 0), at(16, 0, 0), usage.Day)

				return fmt.Errorf("call: %w", err)
			},
			want: usage.ErrResolutionUnavailable,
		},
		{
			name: "both off", opts: []usage.Option{usage.WithHourlyRetention(0), usage.WithDailyRetention(0)},
			call: func(r *usage.Reader) error {
				_, err := r.Totals(context.Background(), "s", nil, at(15, 0, 0), at(16, 0, 0))

				return fmt.Errorf("call: %w", err)
			},
			want: usage.ErrResolutionUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.ErrorIs(t, tt.call(fix.reader(t, tt.opts...)), tt.want)
		})
	}
}

func TestNew(t *testing.T) {
	t.Parallel()

	_, err := usage.New(nil)
	require.ErrorIs(t, err, usage.ErrNilClient)

	client, err := fakeEnv(t).dial()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	_, err = usage.New(client, usage.WithKeyPrefix("a{b"))
	require.ErrorIs(t, err, usage.ErrBadPrefix)

	reader, err := usage.New(client)
	require.NoError(t, err)
	assert.Equal(t, usage.DefaultKeyPrefix, reader.Layout().Prefix())
}

func TestParseGranularity(t *testing.T) {
	t.Parallel()

	for text, want := range map[string]usage.Granularity{"hour": usage.Hour, "day": usage.Day} {
		got, err := usage.ParseGranularity(text)
		require.NoError(t, err)
		assert.Equal(t, want, got)
		assert.Equal(t, text, got.String())
	}

	_, err := usage.ParseGranularity("week")
	require.ErrorIs(t, err, usage.ErrInvalidGranularity)
	assert.Contains(t, usage.Granularity(9).String(), "9")
}

func TestReader_StoreFailures(t *testing.T) {
	t.Parallel()

	t.Run("closed client", func(t *testing.T) {
		t.Parallel()

		fix := fakeEnv(t)
		client, err := fix.dial()
		require.NoError(t, err)

		reader, err := usage.New(client)
		require.NoError(t, err)

		client.Close()

		_, err = reader.LastUsed(t.Context(), "s", []string{"f"})
		require.ErrorIs(t, err, usage.ErrStore)

		_, err = reader.Totals(t.Context(), "s", []string{"f"}, at(15, 0, 0), at(16, 0, 0))
		require.ErrorIs(t, err, usage.ErrStore)

		_, err = reader.Totals(t.Context(), "s", nil, at(15, 0, 0), at(16, 0, 0))
		require.ErrorIs(t, err, usage.ErrStore)

		_, err = reader.UnusedSince(t.Context(), "s", at(16, 0, 0), 0, 1)
		require.ErrorIs(t, err, usage.ErrStore)

		_, err = reader.LastUsed(t.Context(), "s", nil)
		require.ErrorIs(t, err, usage.ErrStore)
	})

	t.Run("error answer", func(t *testing.T) {
		t.Parallel()

		store := valkeyfake.Start(t, clockNow)
		client, err := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
		require.NoError(t, err)
		t.Cleanup(client.Close)

		reader, err := usage.New(client)
		require.NoError(t, err)

		store.Inject(valkeyfake.FaultError, 0)

		_, err = reader.Totals(t.Context(), "s", []string{"f"}, at(15, 0, 0), at(16, 0, 0))
		require.ErrorIs(t, err, usage.ErrStore)
	})

	t.Run("hanging server respects the deadline", func(t *testing.T) {
		t.Parallel()

		store := valkeyfake.Start(t, clockNow)
		client, err := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{store.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
		require.NoError(t, err)
		t.Cleanup(client.Close)

		reader, err := usage.New(client)
		require.NoError(t, err)

		store.Inject(valkeyfake.FaultHang, 0)

		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()

		_, err = reader.LastUsed(ctx, "s", []string{"f"})
		require.ErrorIs(t, err, usage.ErrStore)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestReader_Concurrent(t *testing.T) {
	t.Parallel()

	fix := fakeEnv(t)
	fix.write(t, hourly, standard()...)

	reader := fix.reader(t)

	exp := &valkeyexporter.Exporter{
		Dial: fix.dial, KeyPrefix: fix.prefix, HourlyRetention: hourly, DailyRetention: daily, Now: clockNow,
	}

	t.Cleanup(func() { assert.NoError(t, exp.Close()) })

	var wg sync.WaitGroup

	wg.Go(func() {
		for range 20 {
			assert.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{rec("tenant", "f", 1, at(15, 5, 0))}))
		}
	})

	for range 16 {
		wg.Go(func() {
			for range 10 {
				res, err := reader.Totals(t.Context(), "tenant", []string{"f"}, at(15, 0, 0), at(16, 0, 0))
				if assert.NoError(t, err) {
					assert.GreaterOrEqual(t, res.Counts["f"], int64(18))
				}

				all, err := reader.Totals(t.Context(), "tenant", nil, at(15, 0, 0), at(16, 0, 0))
				if assert.NoError(t, err) {
					assert.GreaterOrEqual(t, all.Counts["f"], int64(18))
				}
			}
		})
	}

	wg.Wait()

	res, err := reader.Totals(t.Context(), "tenant", []string{"f"}, at(15, 0, 0), at(16, 0, 0))
	require.NoError(t, err)
	assert.Equal(t, int64(38), res.Counts["f"])
}

func TestLayout(t *testing.T) {
	t.Parallel()

	layout, err := usage.NewLayout("")
	require.NoError(t, err)

	hourBucket := layout.HourBucket("a}b", time.Date(2099, 6, 15, 14, 5, 0, 0, time.FixedZone("x", 3600)))
	assert.Equal(t, usage.Bucket{
		Key: "semaphore:usage:{a%7Db}:h:2099-06-15T13", Start: at(15, 13, 0), End: at(15, 14, 0),
	}, hourBucket)

	dayBucket := layout.DayBucket("", at(15, 23, 59))
	assert.Equal(
		t,
		usage.Bucket{Key: "semaphore:usage:{%}:d:2099-06-15", Start: at(15, 0, 0), End: at(16, 0, 0)},
		dayBucket,
	)
	assert.Equal(t, "semaphore:usage:{100%25}:last", layout.LastKey("100%"))
}

// TestMachineZone guards the setting of TestMain: [time.Unix] gives local times, and they are not UTC.
func TestMachineZone(t *testing.T) {
	t.Parallel()

	_, offset := time.Unix(at(15, 0, 0).Unix(), 0).Zone()
	assert.Equal(t, 5*3600+1800, offset)
}
