package valkeyexporter_test

import (
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// env is a store that the scenarios run against: the fake of the untagged tests, a real server in the docker tests.
type env struct {
	dial func() (valkey.Client, error)
	// snapshot reads every key under the prefix.
	snapshot func(t *testing.T, prefix string) map[string]entry
}

const (
	hourlyDefault = valkeyexporter.DefaultHourlyRetention
	dailyDefault  = valkeyexporter.DefaultDailyRetention
)

// now is the frozen clock of the package (clocktest.Instant): 2099-06-15 12:00 UTC.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

func at(layout, value string) time.Time {
	parsed, err := time.Parse(layout, value)
	if err != nil {
		panic(err)
	}

	return parsed
}

func usage(set, flag string, count int64, lastUsed time.Time) exporter.ExportableEvent {
	return exporter.NewUsageEvent(set, flag, count, lastUsed, lastUsed.Add(-time.Minute), lastUsed)
}

// batch is one flush of one exporter instance (one replica, or one exporter entry).
type batch struct {
	events []exporter.ExportableEvent
	hourly time.Duration
	daily  time.Duration
	prefix string
}

func std(events ...exporter.ExportableEvent) batch {
	return batch{events: events, hourly: hourlyDefault, daily: dailyDefault}
}

type scenario struct {
	want    func(p string) map[string]entry
	name    string
	batches []batch
	// fakeOnly rows need an instant that is past for the store: a real server has the clock of the machine.
	fakeOnly bool
}

// keys: the layout under test, written out here and not computed by the code under test.
func hourKey(p, set, bucket string) string { return p + ":{" + set + "}:h:" + bucket }
func dayKey(p, set, bucket string) string  { return p + ":{" + set + "}:d:" + bucket }
func lastKey(p, set string) string         { return p + ":{" + set + "}:last" }

func unix(t time.Time) int64 { return t.Unix() }

// hourEntry is an hourly bucket that ends at end and lives retention longer.
func hourEntry(end time.Time, retention time.Duration, counts map[string]int64) entry {
	return entry{hash: counts, expireAt: unix(end.Add(retention))}
}

// lastEntry is a "last" set; it expires the longest retention after the clock.
func lastEntry(horizon time.Duration, members map[string]int64) entry {
	return entry{zset: members, expireAt: unix(now().Add(horizon))}
}

func scenarios() []scenario {
	t1 := time.Date(2099, 6, 15, 11, 59, 30, 250_000_000, time.UTC)
	t0 := time.Date(2099, 6, 15, 11, 0, 0, 0, time.UTC)
	dayEnd := time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC)

	return []scenario{
		{
			name:    "one record makes the four writes",
			batches: []batch{std(usage("tenant", "f", 5, t1))},
			want: func(p string) map[string]entry {
				return map[string]entry{
					hourKey(p, "tenant", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), hourlyDefault, map[string]int64{"f": 5}),
					dayKey(p, "tenant", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 5}),
					lastKey(p, "tenant"):                  lastEntry(dailyDefault, map[string]int64{"f": unix(t1)}),
				}
			},
		},
		{
			name: "several flag sets and windows in one flush add up",
			batches: []batch{std(
				usage("a", "x", 1, t1), usage("a", "x", 2, t1.Add(-10*time.Second)), usage("a", "y", 4, t1),
				usage("b", "x", 8, t1),
			)},
			want: func(p string) map[string]entry {
				return map[string]entry{
					hourKey(p, "a", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), hourlyDefault, map[string]int64{"x": 3, "y": 4}),
					dayKey(p, "a", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"x": 3, "y": 4}),
					lastKey(p, "a"):                  lastEntry(dailyDefault, map[string]int64{"x": unix(t1), "y": unix(t1)}),
					hourKey(p, "b", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), hourlyDefault, map[string]int64{"x": 8}),
					dayKey(p, "b", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"x": 8}),
					lastKey(p, "b"):                  lastEntry(dailyDefault, map[string]int64{"x": unix(t1)}),
				}
			},
		},
		{
			name: "two replicas writing the same flags give exact sums",
			batches: []batch{
				std(usage("s", "f", 10, t1), usage("s", "g", 1, t1)),
				std(usage("s", "f", 32, t1.Add(-time.Second)), usage("s", "g", 2, t1)),
			},
			want: func(p string) map[string]entry {
				return map[string]entry{
					hourKey(p, "s", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), hourlyDefault, map[string]int64{"f": 42, "g": 3}),
					dayKey(p, "s", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 42, "g": 3}),
					lastKey(p, "s"):                  lastEntry(dailyDefault, map[string]int64{"f": unix(t1), "g": unix(t1)}),
				}
			},
		},
		{
			name: "last used never moves backwards",
			batches: []batch{
				std(usage("s", "f", 1, t1), usage("s", "f", 1, t1.Add(-time.Hour))),
				std(usage("s", "f", 1, t1.Add(-2*time.Hour))),
			},
			want: func(p string) map[string]entry {
				return map[string]entry{
					hourKey(p, "s", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), hourlyDefault, map[string]int64{"f": 1}),
					hourKey(p, "s", "2099-06-15T10"): hourEntry(t0, hourlyDefault, map[string]int64{"f": 1}),
					hourKey(p, "s", "2099-06-15T09"): hourEntry(t0.Add(-time.Hour), hourlyDefault, map[string]int64{"f": 1}),
					dayKey(p, "s", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 3}),
					lastKey(p, "s"):                  lastEntry(dailyDefault, map[string]int64{"f": unix(t1)}),
				}
			},
		},
		{
			name: "a window across an hour and a day boundary goes to the bucket of lastUsed",
			batches: []batch{std(
				// a record whose window opened in the previous day and whose last use is after midnight
				exporter.NewUsageEvent("s", "f", 7,
					time.Date(2099, 6, 15, 0, 0, 0, 100_000_000, time.UTC),
					time.Date(2099, 6, 14, 23, 59, 30, 0, time.UTC), time.Date(2099, 6, 15, 0, 0, 30, 0, time.UTC)),
				usage("s", "f", 3, time.Date(2099, 6, 14, 23, 59, 59, 900_000_000, time.UTC)),
			)},
			want: func(p string) map[string]entry {
				midnight := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC)

				return map[string]entry{
					hourKey(p, "s", "2099-06-15T00"): hourEntry(midnight.Add(time.Hour), hourlyDefault, map[string]int64{"f": 7}),
					hourKey(p, "s", "2099-06-14T23"): hourEntry(midnight, hourlyDefault, map[string]int64{"f": 3}),
					dayKey(p, "s", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 7}),
					dayKey(p, "s", "2099-06-14"):     hourEntry(midnight, dailyDefault, map[string]int64{"f": 3}),
					lastKey(p, "s"):                  lastEntry(dailyDefault, map[string]int64{"f": unix(midnight)}),
				}
			},
		},
		{
			name:    "hourly buckets off",
			batches: []batch{{events: []exporter.ExportableEvent{usage("s", "f", 1, t1)}, daily: dailyDefault}},
			want: func(p string) map[string]entry {
				return map[string]entry{
					dayKey(p, "s", "2099-06-15"): hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 1}),
					lastKey(p, "s"):              lastEntry(dailyDefault, map[string]int64{"f": unix(t1)}),
				}
			},
		},
		{
			name:    "daily buckets off keeps last for the hourly retention",
			batches: []batch{{events: []exporter.ExportableEvent{usage("s", "f", 1, t1)}, hourly: 48 * time.Hour}},
			want: func(p string) map[string]entry {
				return map[string]entry{
					hourKey(p, "s", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), 48*time.Hour, map[string]int64{"f": 1}),
					lastKey(p, "s"):                  lastEntry(48*time.Hour, map[string]int64{"f": unix(t1)}),
				}
			},
		},
		{
			name:    "custom prefix and short retention",
			batches: []batch{{events: []exporter.ExportableEvent{usage("s", "f", 1, t1)}, hourly: time.Hour, daily: 2 * time.Hour, prefix: "mine"}},
			want: func(string) map[string]entry {
				return map[string]entry{
					hourKey("mine", "s", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), time.Hour, map[string]int64{"f": 1}),
					dayKey("mine", "s", "2099-06-15"):     hourEntry(dayEnd, 2*time.Hour, map[string]int64{"f": 1}),
					lastKey("mine", "s"):                  lastEntry(2*time.Hour, map[string]int64{"f": unix(t1)}),
				}
			},
		},
		{
			name: "names with spaces, colons, braces, percent signs and unicode keep their own keys",
			batches: []batch{std(
				usage("a b:c", "k k:{x}", 1, t1), usage("a}:{b", "f", 2, t1), usage("a%7D", "f", 4, t1),
				usage("a}", "f", 8, t1), usage("ünï", "ключ", 16, t1), usage("", "f", 32, t1), usage("%", "f", 64, t1),
			)},
			want: func(p string) map[string]entry {
				out := map[string]entry{}

				for _, c := range []struct {
					set, tag, flag string
					count          int64
				}{
					{"a b:c", "a b:c", "k k:{x}", 1},
					{"a}:{b", "a%7D:%7Bb", "f", 2},
					{"a%7D", "a%257D", "f", 4},
					{"a}", "a%7D", "f", 8},
					{"ünï", "ünï", "ключ", 16},
					{"", "%", "f", 32},
					{"%", "%25", "f", 64},
				} {
					out[hourKey(p, c.tag, "2099-06-15T11")] = hourEntry(t0.Add(time.Hour), hourlyDefault, map[string]int64{c.flag: c.count})
					out[dayKey(p, c.tag, "2099-06-15")] = hourEntry(dayEnd, dailyDefault, map[string]int64{c.flag: c.count})
					out[lastKey(p, c.tag)] = lastEntry(dailyDefault, map[string]int64{c.flag: unix(t1)})
				}

				return out
			},
		},
		{
			name: "an instant in another zone is bucketed in UTC",
			batches: []batch{std(&exporter.UsageEvent{
				Kind: exporter.UsageKind, FlagSet: "s", Key: "f", Count: 2, LastUsed: "2099-06-15T16:30:00.000+05:30",
			})},
			want: func(p string) map[string]entry {
				return map[string]entry{
					hourKey(p, "s", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), hourlyDefault, map[string]int64{"f": 2}),
					dayKey(p, "s", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 2}),
					lastKey(p, "s"):                  lastEntry(dailyDefault, map[string]int64{"f": unix(time.Date(2099, 6, 15, 11, 0, 0, 0, time.UTC))}),
				}
			},
		},
		{
			name:     "a record older than every retention leaves nothing behind",
			fakeOnly: true,
			batches: []batch{std(usage("s", "f", 1, now().Add(-40*24*time.Hour)))},
			want:    func(string) map[string]entry { return map[string]entry{} },
		},
		{
			name:     "the last set drops the flags older than the longest retention of the writer",
			fakeOnly: true,
			batches: []batch{
				std(usage("s", "old", 1, now().Add(-20*24*time.Hour))),
				{events: []exporter.ExportableEvent{usage("s", "new", 1, t1)}, hourly: time.Hour, daily: 240 * time.Hour},
			},
			want: func(p string) map[string]entry {
				return map[string]entry{
					hourKey(p, "s", "2099-06-15T11"): hourEntry(t0.Add(time.Hour), time.Hour, map[string]int64{"new": 1}),
					dayKey(p, "s", "2099-06-15"):     hourEntry(dayEnd, 240*time.Hour, map[string]int64{"new": 1}),
					dayKey(p, "s", "2099-05-26"):     hourEntry(time.Date(2099, 5, 27, 0, 0, 0, 0, time.UTC), dailyDefault, map[string]int64{"old": 1}),
					lastKey(p, "s"):                  lastEntry(240*time.Hour, map[string]int64{"new": unix(t1)}),
				}
			},
		},
	}
}

var runCounter atomic.Int64

// runScenarios runs every scenario against a fresh prefix of the store.
func runScenarios(t *testing.T, newEnv func(t *testing.T) env, real bool) {
	t.Helper()

	for _, sc := range scenarios() {
		if real && sc.fakeOnly {
			continue
		}

		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()

			store := newEnv(t)
			unique := "t" + strconv.FormatInt(runCounter.Add(1), 10)

			for _, b := range sc.batches {
				prefix := unique
				if b.prefix != "" {
					prefix = b.prefix
				}

				exp := &valkeyexporter.Exporter{
					Dial: store.dial, KeyPrefix: prefix, HourlyRetention: b.hourly, DailyRetention: b.daily, Now: now,
				}
				defer func() { assert.NoError(t, exp.Close()) }()

				require.NoError(t, exp.Export(logctx.With(t.Context(), logctx.From(t.Context())), b.events))
			}

			prefix := unique
			if sc.batches[0].prefix != "" {
				prefix = sc.batches[0].prefix
			}

			assert.Equal(t, sc.want(prefix), store.snapshot(t, prefix))
		})
	}
}
