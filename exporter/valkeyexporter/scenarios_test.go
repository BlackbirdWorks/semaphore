package valkeyexporter_test

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// env is a store that the scenarios run against: the fake of the untagged tests, a real server in the docker tests.
// entry is what a key holds, read from the fake or from a real server.
type entry = valkeyfake.Entry

type env struct {
	dial func() (valkey.Client, error)
	// snapshot reads every key under the prefix.
	snapshot func(t *testing.T, prefix string) map[string]entry
}

const (
	setSpaced  = "a b:c"
	setBraced  = "a}:{b"
	setUnicode = "ünï"
	flagNew    = "new"

	hourlyDefault = valkeyexporter.DefaultHourlyRetention
	dailyDefault  = valkeyexporter.DefaultDailyRetention
)

// now is the frozen clock of the package (clocktest.Instant): 2099-06-15 12:00 UTC.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

func usage(set, flag string, count int64, lastUsed time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(set, flag, count, lastUsed, lastUsed.Add(-time.Minute), lastUsed)
}

// batch is one flush of one exporter instance (one replica, or one exporter entry).
type batch struct {
	prefix string
	events []exporter.ExportableEvent
	hourly time.Duration
	daily  time.Duration
}

func std(events ...exporter.ExportableEvent) batch {
	return batch{events: events, hourly: hourlyDefault, daily: dailyDefault}
}

type scenario struct {
	want    func(prefix string) map[string]entry
	name    string
	batches []batch
	// fakeOnly rows need an instant that is past for the store: a real server has the clock of the machine.
	fakeOnly bool
}

// keys: the layout under test, written out here and not computed by the code under test.
func hourKey(prefix, set, bucket string) string { return prefix + ":{" + set + "}:h:" + bucket }
func dayKey(prefix, set, bucket string) string  { return prefix + ":{" + set + "}:d:" + bucket }
func lastKey(prefix, set string) string         { return prefix + ":{" + set + "}:last" }

func unix(t time.Time) int64 { return t.Unix() }

// hourEntry is an hourly bucket that ends at end and lives retention longer.
func hourEntry(end time.Time, retention time.Duration, counts map[string]int64) entry {
	return entry{Hash: counts, ExpireAt: unix(end.Add(retention))}
}

// lastEntry is a "last" set; it expires the longest retention after the clock.
func lastEntry(horizon time.Duration, members map[string]int64) entry {
	return entry{ZSet: members, ExpireAt: unix(now().Add(horizon))}
}

func scenarios() []scenario {
	return slices.Concat(countScenarios(), orderScenarios(), settingScenarios())
}

func countScenarios() []scenario {
	lastSeen := time.Date(2099, 6, 15, 11, 59, 30, 250000000, time.UTC)
	hourStart := time.Date(2099, 6, 15, 11, 0, 0, 0, time.UTC)
	dayEnd := time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC)

	return []scenario{
		{
			name:    "one record makes the four writes",
			batches: []batch{std(usage("tenant", "f", 5, lastSeen))},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "tenant", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 5},
					),
					dayKey(prefix, "tenant", "2099-06-15"): hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 5}),
					lastKey(prefix, "tenant"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(lastSeen)},
					),
				}
			},
		},
		{
			name: "several flag sets and windows in one flush add up",
			batches: []batch{
				std(
					usage(
						"a",
						"x",
						1,
						lastSeen,
					),
					usage("a", "x", 2, lastSeen.Add(-10*time.Second)),
					usage("a", "y", 4, lastSeen),
					usage("b", "x", 8, lastSeen),
				),
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "a", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"x": 3, "y": 4},
					),
					dayKey(prefix, "a", "2099-06-15"): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"x": 3, "y": 4},
					),
					lastKey(prefix, "a"): lastEntry(
						dailyDefault,
						map[string]int64{"x": unix(lastSeen), "y": unix(lastSeen)},
					),
					hourKey(prefix, "b", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"x": 8},
					),
					dayKey(prefix, "b", "2099-06-15"): hourEntry(dayEnd, dailyDefault, map[string]int64{"x": 8}),
					lastKey(prefix, "b"):              lastEntry(dailyDefault, map[string]int64{"x": unix(lastSeen)}),
				}
			},
		},
		{
			name: "two replicas writing the same flags give exact sums",
			batches: []batch{
				std(usage("s", "f", 10, lastSeen), usage("s", "g", 1, lastSeen)),
				std(usage("s", "f", 32, lastSeen.Add(-time.Second)), usage("s", "g", 2, lastSeen)),
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 42, "g": 3},
					),
					dayKey(prefix, "s", "2099-06-15"): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"f": 42, "g": 3},
					),
					lastKey(prefix, "s"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(lastSeen), "g": unix(lastSeen)},
					),
				}
			},
		},
	}
}

func orderScenarios() []scenario {
	lastSeen := time.Date(2099, 6, 15, 11, 59, 30, 250000000, time.UTC)
	hourStart := time.Date(2099, 6, 15, 11, 0, 0, 0, time.UTC)
	dayEnd := time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC)

	return []scenario{
		{
			name: "last used never moves backwards",
			batches: []batch{
				std(usage("s", "f", 1, lastSeen), usage("s", "f", 1, lastSeen.Add(-time.Hour))),
				std(usage("s", "f", 1, lastSeen.Add(-2*time.Hour))),
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 1},
					),
					hourKey(prefix, "s", "2099-06-15T10"): hourEntry(
						hourStart,
						hourlyDefault,
						map[string]int64{"f": 1},
					),
					hourKey(prefix, "s", "2099-06-15T09"): hourEntry(
						hourStart.Add(-time.Hour),
						hourlyDefault,
						map[string]int64{"f": 1},
					),
					dayKey(prefix, "s", "2099-06-15"): hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 3}),
					lastKey(prefix, "s"):              lastEntry(dailyDefault, map[string]int64{"f": unix(lastSeen)}),
				}
			},
		},
		{
			name: "a window across an hour and a day boundary goes to the bucket of lastUsed",
			batches: []batch{std(
				// a record whose window opened in the previous day and whose last use is after midnight
				exporter.NewUsageEvent("s", "f", 7,
					time.Date(2099, 6, 15, 0, 0, 0, 100000000, time.UTC),
					time.Date(2099, 6, 14, 23, 59, 30, 0, time.UTC), time.Date(2099, 6, 15, 0, 0, 30, 0, time.UTC)),
				usage("s", "f", 3, time.Date(2099, 6, 14, 23, 59, 59, 900000000, time.UTC)),
			)},
			want: func(prefix string) map[string]entry {
				midnight := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC)

				return map[string]entry{
					hourKey(prefix, "s", "2099-06-15T00"): hourEntry(
						midnight.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 7},
					),
					hourKey(prefix, "s", "2099-06-14T23"): hourEntry(midnight, hourlyDefault, map[string]int64{"f": 3}),
					dayKey(prefix, "s", "2099-06-15"):     hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 7}),
					dayKey(prefix, "s", "2099-06-14"):     hourEntry(midnight, dailyDefault, map[string]int64{"f": 3}),
					lastKey(prefix, "s"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(midnight)},
					),
				}
			},
		},
		{
			name:    "hourly buckets off",
			batches: []batch{{events: []exporter.ExportableEvent{usage("s", "f", 1, lastSeen)}, daily: dailyDefault}},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					dayKey(prefix, "s", "2099-06-15"): hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 1}),
					lastKey(prefix, "s"):              lastEntry(dailyDefault, map[string]int64{"f": unix(lastSeen)}),
				}
			},
		},
	}
}

func settingScenarios() []scenario {
	lastSeen := time.Date(2099, 6, 15, 11, 59, 30, 250000000, time.UTC)
	hourStart := time.Date(2099, 6, 15, 11, 0, 0, 0, time.UTC)
	dayEnd := time.Date(2099, 6, 16, 0, 0, 0, 0, time.UTC)

	return []scenario{
		{
			name: "daily buckets off keeps last for the hourly retention",
			batches: []batch{
				{events: []exporter.ExportableEvent{usage("s", "f", 1, lastSeen)}, hourly: 48 * time.Hour},
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						48*time.Hour,
						map[string]int64{"f": 1},
					),
					lastKey(prefix, "s"): lastEntry(48*time.Hour, map[string]int64{"f": unix(lastSeen)}),
				}
			},
		},
		{
			name: "custom prefix and short retention",
			batches: []batch{
				{
					events: []exporter.ExportableEvent{usage("s", "f", 1, lastSeen)},
					hourly: time.Hour,
					daily:  2 * time.Hour,
					prefix: "mine",
				},
			},
			want: func(string) map[string]entry {
				return map[string]entry{
					hourKey("mine", "s", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						time.Hour,
						map[string]int64{"f": 1},
					),
					dayKey("mine", "s", "2099-06-15"): hourEntry(dayEnd, 2*time.Hour, map[string]int64{"f": 1}),
					lastKey("mine", "s"):              lastEntry(2*time.Hour, map[string]int64{"f": unix(lastSeen)}),
				}
			},
		},
		{
			name: "names with spaces, colons, braces, percent signs and unicode keep their own keys",
			batches: []batch{
				std(
					usage(setSpaced, "k k:{x}", 1, lastSeen),
					usage(setBraced, "f", 2, lastSeen),
					usage("a%7D", "f", 4, lastSeen),
					usage(
						"a}",
						"f",
						8,
						lastSeen,
					),
					usage(setUnicode, "ключ", 16, lastSeen),
					usage("", "f", 32, lastSeen),
					usage("%", "f", 64, lastSeen),
				),
			},
			want: func(prefix string) map[string]entry {
				out := map[string]entry{}

				for _, row := range []struct {
					set, tag, flag string
					count          int64
				}{
					{setSpaced, setSpaced, "k k:{x}", 1},
					{setBraced, "a%7D:%7Bb", "f", 2},
					{"a%7D", "a%257D", "f", 4},
					{"a}", "a%7D", "f", 8},
					{setUnicode, setUnicode, "ключ", 16},
					{"", "%", "f", 32},
					{"%", "%25", "f", 64},
				} {
					out[hourKey(prefix, row.tag, "2099-06-15T11")] = hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{row.flag: row.count},
					)
					out[dayKey(prefix, row.tag, "2099-06-15")] = hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{row.flag: row.count},
					)
					out[lastKey(prefix, row.tag)] = lastEntry(dailyDefault, map[string]int64{row.flag: unix(lastSeen)})
				}

				return out
			},
		},
		{
			name: "an instant in another zone is bucketed in UTC",
			batches: []batch{std(&exporter.UsageEvent{
				Kind: exporter.UsageKind, FlagSet: "s", Key: "f", Count: 2, LastUsed: "2099-06-15T16:30:00.000+05:30",
			})},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 2},
					),
					dayKey(prefix, "s", "2099-06-15"): hourEntry(dayEnd, dailyDefault, map[string]int64{"f": 2}),
					lastKey(prefix, "s"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(time.Date(2099, 6, 15, 11, 0, 0, 0, time.UTC))},
					),
				}
			},
		},
		{
			name:     "a record older than every retention leaves nothing behind",
			fakeOnly: true,
			batches:  []batch{std(usage("s", "f", 1, now().Add(-40*24*time.Hour)))},
			want:     func(string) map[string]entry { return map[string]entry{} },
		},
		{
			name:     "the last set drops the flags older than the longest retention of the writer",
			fakeOnly: true,
			batches: []batch{
				std(usage("s", "old", 1, now().Add(-20*24*time.Hour))),
				{
					events: []exporter.ExportableEvent{usage("s", flagNew, 1, lastSeen)},
					hourly: time.Hour,
					daily:  240 * time.Hour,
				},
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", "2099-06-15T11"): hourEntry(
						hourStart.Add(time.Hour),
						time.Hour,
						map[string]int64{flagNew: 1},
					),
					dayKey(prefix, "s", "2099-06-15"): hourEntry(dayEnd, 240*time.Hour, map[string]int64{flagNew: 1}),
					dayKey(prefix, "s", "2099-05-26"): hourEntry(
						time.Date(2099, 5, 27, 0, 0, 0, 0, time.UTC),
						dailyDefault,
						map[string]int64{"old": 1},
					),
					lastKey(prefix, "s"): lastEntry(240*time.Hour, map[string]int64{flagNew: unix(lastSeen)}),
				}
			},
		},
	}
}

// runScenarios runs every scenario against a fresh prefix of the store.
func runScenarios(t *testing.T, newEnv func(t *testing.T) env, onRealStore bool) {
	t.Helper()

	for index, scen := range scenarios() {
		if onRealStore && scen.fakeOnly {
			continue
		}

		t.Run(scen.name, func(t *testing.T) {
			t.Parallel()

			store := newEnv(t)
			unique := "t" + strconv.Itoa(index)

			for _, b := range scen.batches {
				prefix := unique
				if b.prefix != "" {
					prefix = b.prefix
				}

				exp := &valkeyexporter.Exporter{
					Dial: store.dial, KeyPrefix: prefix, HourlyRetention: b.hourly, DailyRetention: b.daily, Now: now,
				}

				t.Cleanup(func() { assert.NoError(t, exp.Close()) })

				require.NoError(t, exp.Export(logctx.With(t.Context(), logctx.From(t.Context())), b.events))
			}

			prefix := unique
			if scen.batches[0].prefix != "" {
				prefix = scen.batches[0].prefix
			}

			assert.Equal(t, scen.want(prefix), store.snapshot(t, prefix))
		})
	}
}
