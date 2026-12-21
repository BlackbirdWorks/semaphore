// Package clock is the one place that reads the clock for the data that semaphore stamps, compares or evaluates
// against (evaluation dates, event creation dates, cache refresh dates, rate-limit windows, token lifetimes) and for
// the time that it measures (durations, intervals, deadlines of the process).
//
// There are two readings, and a time is never both:
//   - [Now] is a date: the wall clock, in UTC. What is stamped, stored, printed, served, logged or compared with a
//     date of a file, of a header or of a token is a [Now] (a time never depends on the zone of the machine).
//   - [Mono] and [Start] are elapsed time: they carry the monotonic reading of the machine, so that a step of the
//     system clock (NTP, a resumed virtual machine) does not change a duration. A duration is [Since] of a [Start], a
//     bound or an interval of the process is built from [Mono], and such a time is never formatted or sent.
//
// The two cannot be one value: the standard library drops the monotonic reading in [time.Time.UTC], [time.Time.In]
// and [time.Time.Local] (setLoc calls stripMono), and the only way to a time in UTC with the reading is [time.Now]
// with [time.Local] set to UTC, which a program must not do.
//
// It is a leaf package so that every package can import it without a cycle.
package clock

import (
	"time"
)

// The hooks of the tests: a test package replaces them once, from its TestMain, with [Pin] (see the clocktest
// package). They are the only package-level variables that semaphore allows, on purpose: the alternative is to thread
// a clock through every constructor, evaluation and log call for the benefit of tests.
//
//nolint:gochecknoglobals // single allowed globals so tests can swap the clock via clocktest
var (
	wall = utcNow
	//nolint:forbidigo // implements clock.Mono
	mono = time.Now
)

// Mark is the start of a measured duration. It has no date: it cannot be printed or compared with one.
type Mark struct{ at time.Time }

// utcNow is [time.Now] in UTC, with no monotonic reading.
//
//nolint:forbidigo // implements clock.Now
func utcNow() time.Time { return time.Now().UTC() }

// Now returns the current date, in UTC. It is the clock of every stamp. Never compute an elapsed time from it: use
// [Start] and [Since], which a step of the system clock does not change.
func Now() time.Time { return wall() }

// Mono returns the current time with the monotonic reading, for a bound or an interval of the process (the next slot
// of a gate, the deadline of a drain, the window of a token bucket): the difference of two of them, and
// [time.Time.Add], [time.Time.Before] and [time.Time.After] between them, are not changed by a step of the system
// clock. Its zone is the one of the machine: never format it, store it for output or compare it with a date.
func Mono() time.Time { return mono() }

// Start begins the measure of an elapsed time.
func Start() Mark { return Mark{at: mono()} }

// IsZero tells that the mark was never started (the zero value of a status that nothing stamped).
func (m Mark) IsZero() bool { return m.at.IsZero() }

// Since is the time elapsed since the mark, never negative and not changed by a step of the system clock. The zero
// Mark was never started: no time has been measured, so Since returns 0 for it (not the time since the year 1).
func Since(start Mark) time.Duration {
	if start.IsZero() {
		return 0
	}

	return max(mono().Sub(start.at), 0)
}

// Pin replaces the two readings. Only a test package calls it, from its TestMain (the clocktest package): production
// code never does, and an architecture test checks it.
func Pin(date, elapsed func() time.Time) { wall, mono = date, elapsed }
