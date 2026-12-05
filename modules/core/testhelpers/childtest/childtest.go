// Package childtest runs the test that calls it again in a new process of the same test binary, for the helpers that
// need a process of their own (a zone, a clock that a test drives): [Run] reports what the child did as the parent
// test, a pass, a skip with the reason of the child, or a failure with the output of the child.
package childtest

import (
	"bytes"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// selfExe is this test binary, as Linux names it (the tests of semaphore run on Linux).
const selfExe = "/proc/self/exe"

// skipReason matches a log line of a test in the verbose output: the file and line, then the text.
var skipReason = regexp.MustCompile(`^\s+\S+\.go:\d+: ?(.*)$`)

// Run runs the top-level test of t again in a new process, with env added to the environment (the marker that tells
// the child to run the body, and what the body needs). The child fails: the parent fails with its output. The child
// skips: the parent skips with the reason of the child (a body that skipped proved nothing, and a pass would hide it).
func Run(t *testing.T, env ...string) {
	t.Helper()

	function, _, _ := strings.Cut(t.Name(), "/")

	cmd := exec.CommandContext(t.Context(), selfExe)
	cmd.Args = append(cmd.Args, "-test.run=^"+regexp.QuoteMeta(function)+"$", "-test.v")
	cmd.Env = append(append(os.Environ(), env...), "GOCOVERDIR="+t.TempDir())

	var out bytes.Buffer

	cmd.Stdout, cmd.Stderr = &out, &out
	require.NoError(t, cmd.Run(), out.String())

	reason, skipped := skipped(out.String(), function)
	if skipped {
		t.Skip(reason)
	}
}

// skipped tells whether the output of the child says that the top-level test function skipped, and why: the verbose
// output prints the reason (the log lines of the test) just before the "--- SKIP" line of the test.
func skipped(output, function string) (string, bool) {
	lines := strings.Split(output, "\n")
	header := "--- SKIP: " + function + " "

	for i, line := range lines {
		if !strings.HasPrefix(line, header) {
			continue
		}

		var reasons []string

		for j := i - 1; j >= 0; j-- {
			match := skipReason.FindStringSubmatch(lines[j])
			if match == nil {
				break
			}

			reasons = append([]string{match[1]}, reasons...)
		}

		return "the child skipped: " + strings.Join(reasons, " "), true
	}

	return "", false
}
