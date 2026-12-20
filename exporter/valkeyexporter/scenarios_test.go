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
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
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
	flagOld    = "old"

	hourlyDefault = usagefold.DefaultHourlyRetention
	dailyDefault  = usagefold.DefaultDailyRetention
)

// now is the one instant of the exporter tests, given to every exporter as its clock. It is not clocktest.Instant: the
// docker tests run against a real server, which drops a key whose expiry is already past on the clock of the machine,
// so the instant lies far in the future. Every other instant of the tests is an offset of it.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

const (
	hourText = "2006-01-02T15"
	dayText  = "2006-01-02"
	// stampText is the layout of the instants of a usage record.
	stampText = "2006-01-02T15:04:05.000Z07:00"
)

// lastSeenOf is the instant the records of the scenarios were last used: half a minute before the end of the hour
// that holds now.
func lastSeenOf() time.Time { return now().Add(-30*time.Second + 250*time.Millisecond) }

// hourStartOf is the start of the hour of lastSeenOf.
func hourStartOf() time.Time { return lastSeenOf().Truncate(time.Hour) }

// midnightOf is the start of the day of now.
func midnightOf() time.Time { return now().Truncate(24 * time.Hour) }

func usage(set, flag string, count int64, lastUsed time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     set,
		Key:         flag,
		Count:       count,
		LastUsed:    lastUsed,
		WindowStart: lastUsed.Add(-time.Minute),
		WindowEnd:   lastUsed,
	})
}

// batch is one flush of one exporter instance (one replica, or one exporter entry).
type batch struct {
	prefix string
	events []exporter.ExportableEvent
	hourly time.Duration
	daily  time.Duration
	// last is the retention of the last-use set; zero never prunes.
	last time.Duration
}

func std(events ...exporter.ExportableEvent) batch {
	return batch{events: events, hourly: hourlyDefault, daily: dailyDefault, last: dailyDefault}
}

type scenario struct {
	want    func(prefix string) map[string]entry
	name    string
	batches []batch
	// fakeOnly rows need an instant that is past for the store: a real server has the clock of the machine.
	fakeOnly bool
}

// keys: the layout under test, written out here and not computed by the code under test.
func hourKey(prefix, set, bucket string) string { return prefix + ":v1:{" + set + "}:h:" + bucket }
func dayKey(prefix, set, bucket string) string  { return prefix + ":v1:{" + set + "}:d:" + bucket }
func lastKey(prefix, set string) string         { return prefix + ":v1:{" + set + "}:last" }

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
	lastSeen := lastSeenOf()
	hourStart := hourStartOf()
	midnight := midnightOf()
	dayEnd := midnight.Add(24 * time.Hour)

	return []scenario{
		{
			name:    "one record makes the four writes",
			batches: []batch{std(usage("tenant", "f", 5, lastSeen))},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "tenant", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 5},
					),
					dayKey(prefix, "tenant", midnight.Format(dayText)): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"f": 5},
					),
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
					hourKey(prefix, "a", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"x": 3, "y": 4},
					),
					dayKey(prefix, "a", midnight.Format(dayText)): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"x": 3, "y": 4},
					),
					lastKey(prefix, "a"): lastEntry(
						dailyDefault,
						map[string]int64{"x": unix(lastSeen), "y": unix(lastSeen)},
					),
					hourKey(prefix, "b", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"x": 8},
					),
					dayKey(prefix, "b", midnight.Format(dayText)): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"x": 8},
					),
					lastKey(prefix, "b"): lastEntry(
						dailyDefault,
						map[string]int64{"x": unix(lastSeen)},
					),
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
					hourKey(prefix, "s", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 42, "g": 3},
					),
					dayKey(prefix, "s", midnight.Format(dayText)): hourEntry(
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
	lastSeen := lastSeenOf()
	hourStart := hourStartOf()
	midnight := midnightOf()
	dayEnd := midnight.Add(24 * time.Hour)

	return []scenario{
		{
			name: "last used never moves backwards",
			batches: []batch{
				std(usage("s", "f", 1, lastSeen), usage("s", "f", 1, lastSeen.Add(-time.Hour))),
				std(usage("s", "f", 1, lastSeen.Add(-2*time.Hour))),
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 1},
					),
					hourKey(prefix, "s", hourStart.Add(-time.Hour).Format(hourText)): hourEntry(
						hourStart,
						hourlyDefault,
						map[string]int64{"f": 1},
					),
					hourKey(prefix, "s", hourStart.Add(-2*time.Hour).Format(hourText)): hourEntry(
						hourStart.Add(-time.Hour),
						hourlyDefault,
						map[string]int64{"f": 1},
					),
					dayKey(prefix, "s", midnight.Format(dayText)): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"f": 3},
					),
					lastKey(prefix, "s"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(lastSeen)},
					),
				}
			},
		},
		{
			name: "a window across an hour and a day boundary goes to the bucket of lastUsed",
			batches: []batch{std(
				// a record whose window opened in the previous day and whose last use is after midnight
				exporter.NewUsageEvent(&exporter.UsageEventParams{
					FlagSet:     "s",
					Key:         "f",
					Count:       7,
					LastUsed:    midnight.Add(100 * time.Millisecond),
					WindowStart: midnight.Add(-30 * time.Second),
					WindowEnd:   midnight.Add(30 * time.Second),
				}),
				usage("s", "f", 3, midnight.Add(-100*time.Millisecond)),
			)},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", midnight.Format(hourText)): hourEntry(
						midnight.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 7},
					),
					hourKey(prefix, "s", midnight.Add(-time.Hour).Format(hourText)): hourEntry(
						midnight,
						hourlyDefault,
						map[string]int64{"f": 3},
					),
					dayKey(prefix, "s", midnight.Format(dayText)): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"f": 7},
					),
					dayKey(prefix, "s", midnight.Add(-24*time.Hour).Format(dayText)): hourEntry(
						midnight,
						dailyDefault,
						map[string]int64{"f": 3},
					),
					lastKey(prefix, "s"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(midnight)},
					),
				}
			},
		},
		{
			name: "hourly buckets off",
			batches: []batch{
				{
					events: []exporter.ExportableEvent{
						usage("s", "f", 1, lastSeen),
					},
					daily: dailyDefault,
					last:  dailyDefault,
				},
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					dayKey(prefix, "s", midnight.Format(dayText)): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"f": 1},
					),
					lastKey(prefix, "s"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(lastSeen)},
					),
				}
			},
		},
	}
}

func settingScenarios() []scenario {
	lastSeen := lastSeenOf()
	hourStart := hourStartOf()
	midnight := midnightOf()
	dayEnd := midnight.Add(24 * time.Hour)
	oldAge := 20 * 24 * time.Hour
	oldDay := midnight.Add(-oldAge)

	return []scenario{
		{
			name: "daily buckets off keeps last for the hourly retention",
			batches: []batch{
				{
					events: []exporter.ExportableEvent{usage("s", "f", 1, lastSeen)},
					hourly: 48 * time.Hour,
					last:   48 * time.Hour,
				},
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", hourStart.Format(hourText)): hourEntry(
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
					last:   2 * time.Hour,
					prefix: "mine",
				},
			},
			want: func(string) map[string]entry {
				return map[string]entry{
					hourKey("mine", "s", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						time.Hour,
						map[string]int64{"f": 1},
					),
					dayKey("mine", "s", midnight.Format(dayText)): hourEntry(
						dayEnd,
						2*time.Hour,
						map[string]int64{"f": 1},
					),
					lastKey("mine", "s"): lastEntry(
						2*time.Hour,
						map[string]int64{"f": unix(lastSeen)},
					),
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
					out[hourKey(prefix, row.tag, hourStart.Format(hourText))] = hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{row.flag: row.count},
					)
					out[dayKey(prefix, row.tag, midnight.Format(dayText))] = hourEntry(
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
				Kind: exporter.UsageKind, FlagSet: "s", Key: "f", Count: 2,
				LastUsed:     hourStart.In(time.FixedZone("plus-five-thirty", 5*3600+30*60)).Format(stampText),
				WindowStart:  "",
				WindowEnd:    "",
				CreationDate: 0,
			})},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						hourlyDefault,
						map[string]int64{"f": 2},
					),
					dayKey(prefix, "s", midnight.Format(dayText)): hourEntry(
						dayEnd,
						dailyDefault,
						map[string]int64{"f": 2},
					),
					lastKey(prefix, "s"): lastEntry(
						dailyDefault,
						map[string]int64{"f": unix(hourStart)},
					),
				}
			},
		},
		{
			name:     "the last set outlives the buckets by its own retention",
			fakeOnly: true,
			batches: []batch{
				{
					events: []exporter.ExportableEvent{
						usage("s", flagOld, 1, now().Add(-40*24*time.Hour)), usage("s", flagNew, 1, lastSeen),
					},
					hourly: hourlyDefault, daily: dailyDefault, last: usagefold.DefaultLastUsedRetention,
				},
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour), hourlyDefault, map[string]int64{flagNew: 1}),
					dayKey(prefix, "s", midnight.Format(dayText)): hourEntry(
						dayEnd, dailyDefault, map[string]int64{flagNew: 1}),
					lastKey(prefix, "s"): lastEntry(usagefold.DefaultLastUsedRetention,
						map[string]int64{flagOld: unix(now().Add(-40 * 24 * time.Hour)), flagNew: unix(lastSeen)}),
				}
			},
		},
		{
			name:     "a last retention of zero never prunes and keeps no expiry",
			fakeOnly: true,
			batches: []batch{
				{
					events: []exporter.ExportableEvent{usage("s", flagOld, 1, now().Add(-900*24*time.Hour))},
					hourly: hourlyDefault, daily: dailyDefault,
				},
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					lastKey(prefix, "s"): {ZSet: map[string]int64{flagOld: unix(now().Add(-900 * 24 * time.Hour))}},
				}
			},
		},
		{
			name:     "a record older than every retention leaves nothing behind",
			fakeOnly: true,
			batches:  []batch{std(usage("s", "f", 1, midnightOf().Add(-40*24*time.Hour)))},
			want:     func(string) map[string]entry { return map[string]entry{} },
		},
		{
			name:     "the last set drops the flags older than the longest retention of the writer",
			fakeOnly: true,
			batches: []batch{
				std(usage("s", flagOld, 1, oldDay)),
				{
					events: []exporter.ExportableEvent{usage("s", flagNew, 1, lastSeen)},
					hourly: time.Hour,
					daily:  240 * time.Hour,
					last:   240 * time.Hour,
				},
			},
			want: func(prefix string) map[string]entry {
				return map[string]entry{
					hourKey(prefix, "s", hourStart.Format(hourText)): hourEntry(
						hourStart.Add(time.Hour),
						time.Hour,
						map[string]int64{flagNew: 1},
					),
					dayKey(prefix, "s", midnight.Format(dayText)): hourEntry(
						dayEnd,
						240*time.Hour,
						map[string]int64{flagNew: 1},
					),
					dayKey(prefix, "s", oldDay.Format(dayText)): hourEntry(
						oldDay.Add(24*time.Hour),
						dailyDefault,
						map[string]int64{flagOld: 1},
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
					Dial: store.dial, KeyPrefix: prefix, HourlyRetention: b.hourly, DailyRetention: b.daily,
					LastUsedRetention: b.last, Now: now,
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
