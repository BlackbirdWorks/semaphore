// Package clock is the one place that reads the wall clock for the data that semaphore stamps,
// compares or evaluates against (evaluation dates, event creation dates, cache refresh dates,
// rate-limit windows, token lifetimes, log timestamps).
//
// It is a leaf package so that every package can import it without a cycle.
package clock

import "time"

// Now returns the current time, in UTC: a time that semaphore stamps, prints or serves never depends on the zone of
// the machine. It is [time.Now] in UTC unless a test package replaced it in its TestMain
// (see the clocktest package): production code must not assign it.
//
// It is the only package-level variable that semaphore allows, on purpose: the alternative is to
// thread a clock through every constructor, evaluation and log call for the benefit of tests.
// Measured durations (time.Since, deadlines of network connections, retry back-offs) do not go
// through it: they need the real clock.
//
//nolint:gochecknoglobals // single allowed global so tests can swap wall-clock time via clocktest
var Now = utcNow

// utcNow is [time.Now] in UTC. The monotonic reading is dropped with the zone: a wall-clock difference of two stamps
// is what the callers of Now compute.
func utcNow() time.Time { return time.Now().UTC() }
