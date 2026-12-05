// Package clocktest pins clock.Now for the tests of a package.
//
// A test package whose code under test reads the clock calls Freeze once, from its TestMain,
// before m.Run, and builds its fixtures relative to Instant. Tests never reassign clock.Now and
// never restore it: a test that needs another instant passes it explicitly (evaluation date,
// currentDateTime, ...).
package clocktest

import (
	"bytes"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Instant is the fixed instant that Freeze pins the clock to.
func Instant() time.Time {
	return time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
}

// Freeze pins the dates and the elapsed time of the clock to Instant (an elapsed time is zero). Call it from
// TestMain only, before m.Run.
func Freeze() {
	instant := Instant()

	clock.Pin(func() time.Time { return instant }, func() time.Time { return instant })
}

// FreezeStepping pins the clock to a deterministic stepping clock: the first read returns Instant, and
// every following read returns a time that is step later than the previous one (strictly increasing
// and safe for concurrent use, with no relation to the real time). The two readings (clock.Now and clock.Mono,
// clock.Start and clock.Since) share one counter, so a read of either one moves both: a test that steps time by
// reading clock.Now moves a component that runs on clock.Mono (a breaker cool-down, a gate, a limiter window) as
// much. It is for the packages whose tests assert that a date advances (a cache refresh after a poll or a forced
// refresh). Call it from TestMain only, before m.Run, and never reassign the clock afterwards.
func FreezeStepping(step time.Duration) {
	var reads atomic.Int64

	instant := Instant()
	next := func() time.Time { return instant.Add(time.Duration(reads.Add(1)-1) * step) }

	clock.Pin(next, next)
}

// Control drives the two readings of the clock apart, for [Isolated]: a step of the system clock moves the dates and
// leaves the elapsed time alone, as NTP or a resumed virtual machine does.
type Control struct {
	wall    atomic.Int64
	elapsed atomic.Int64
}

// StepWall moves the dates of the clock by d, which may be negative: the system clock was set.
func (c *Control) StepWall(d time.Duration) { c.wall.Add(int64(d)) }

// StepElapsed moves the elapsed time by d: time passed.
func (c *Control) StepElapsed(d time.Duration) { c.elapsed.Add(int64(d)) }

// childEnv marks the process that runs the body of [Isolated].
const childEnv = "SEMAPHORE_CLOCKTEST_CHILD"

// selfExe is this test binary, as Linux names it (the tests of semaphore run on Linux).
const selfExe = "/proc/self/exe"

// Isolated runs body in a new process of the test binary, in which only this test runs, with a clock that body
// drives: the two readings start at [Instant] and move only by [Control.StepWall] and [Control.StepElapsed]. The test
// must call it first, from a top-level test function, and do nothing else; no other test shares the clock it changes.
func Isolated(t *testing.T, body func(t *testing.T, c *Control)) {
	t.Helper()

	if os.Getenv(childEnv) != "" {
		control := &Control{}
		control.wall.Store(Instant().UnixNano())
		control.elapsed.Store(Instant().UnixNano())

		clock.Pin(
			func() time.Time { return time.Unix(0, control.wall.Load()).UTC() },
			func() time.Time { return time.Unix(0, control.elapsed.Load()) },
		)
		body(t, control)

		return
	}

	function, _, _ := strings.Cut(t.Name(), "/")
	cmd := exec.CommandContext(t.Context(), selfExe)
	cmd.Args = append(cmd.Args, "-test.run=^"+regexp.QuoteMeta(function)+"$")
	cmd.Env = append(os.Environ(), childEnv+"=1", "GOCOVERDIR="+t.TempDir())

	var out bytes.Buffer

	cmd.Stdout, cmd.Stderr = &out, &out
	require.NoError(t, cmd.Run(), out.String())
}
