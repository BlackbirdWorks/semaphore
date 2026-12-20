package valkeystore_test

import (
	"time"
)

// nowDay is the day of the month of [now].
const nowDay = 16

// now is the one instant of these tests: the clock of the fake server and of the real one, the clock of the exporter
// and of the reader. It is not clocktest.Instant: the docker tests run against a real server, which drops a key whose
// expiry is already past on the clock of the machine, so the instant lies far in the future. Every other instant is
// an offset of it.
func now() time.Time { return time.Date(2099, 6, nowDay, 12, 0, 0, 0, time.UTC) }

// yesterday is the instant at the given hour of the day before the day of now, in UTC.
func yesterday(hour int) time.Time {
	return now().Truncate(24 * time.Hour).Add(-24*time.Hour + time.Duration(hour)*time.Hour)
}
