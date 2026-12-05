// Package zonetest runs a test body in processes whose local time zone is not UTC, to prove that a result does not
// depend on the zone of the machine.
//
// The zone of a process is read from TZ when it starts, and a test never changes it in its own process (that would
// leave a global changed for the parallel tests). [Each] runs the test again, in a new process of the same test binary
// for each zone, and the body runs there.
package zonetest

import (
	"bytes"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	_ "time/tzdata" // the zones below do not depend on the zone files of the machine

	"github.com/stretchr/testify/require"
)

// selfExe is this test binary, as Linux names it (the tests of semaphore run on Linux).
const selfExe = "/proc/self/exe"

// childEnv marks the process that runs the body.
const childEnv = "SEMAPHORE_ZONETEST_CHILD"

// Zones are the zones that [Each] uses: UTC, a zone behind it with daylight saving time, one ahead of it by a half
// hour, and one that is ahead of it by more than twelve hours.
func Zones() []string {
	return []string{"UTC", "America/Chicago", "Asia/Kolkata", "Pacific/Kiritimati"}
}

// Each runs body in a process for each of [Zones]. It must be called from the top of a test function (not from a
// subtest), and the test must do nothing else: in the new process, the same call runs body in the test itself.
func Each(t *testing.T, body func(t *testing.T)) {
	t.Helper()

	if os.Getenv(childEnv) != "" {
		body(t)

		return
	}

	function, _, _ := strings.Cut(t.Name(), "/")

	for _, zone := range Zones() {
		t.Run("TZ="+zone, func(t *testing.T) {
			t.Parallel()

			cmd := exec.CommandContext(t.Context(), selfExe)
			cmd.Args = append(cmd.Args, "-test.run=^"+regexp.QuoteMeta(function)+"$")
			cmd.Env = append(os.Environ(), "TZ="+zone, childEnv+"=1", "GOCOVERDIR="+t.TempDir())

			var out bytes.Buffer

			cmd.Stdout, cmd.Stderr = &out, &out
			require.NoError(t, cmd.Run(), out.String())
		})
	}
}
