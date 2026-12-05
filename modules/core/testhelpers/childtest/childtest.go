// Package childtest runs the test that calls it again in a new process of the same test binary, for the helpers that
// need a process of their own (a zone, a clock that a test drives): [Run] reports what the child did as the parent
// test, a pass, a skip with the reason of the child, or a failure with the output of the child.
package childtest

import (
	"bytes"
	"flag"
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
	coverDir := t.TempDir()

	// a run with coverage gives the child the directory of the parent for its counters: go test merges what the
	// children wrote into the profile. The child gets no profile file of its own, so it never overwrites the one of
	// the parent, and the files of parallel children have different names.
	if dir := parentCoverDir(); dir != "" {
		coverDir = dir

		cmd.Args = append(cmd.Args, "-test.gocoverdir="+dir)
	}

	cmd.Env = append(append(os.Environ(), env...), "GOCOVERDIR="+coverDir)

	var out bytes.Buffer

	cmd.Stdout, cmd.Stderr = &out, &out
	require.NoError(t, cmd.Run(), out.String())

	reason, skipped := skipped(out.String(), function)
	if skipped {
		t.Skip(reason)
	}

	// a child that exits 0 without running the body (a pattern that matches no test, an os.Exit) proved nothing
	require.Contains(t, "\n"+out.String(), "\n--- PASS: "+function+" ",
		"the child exited 0 but did not report that the test passed: it did not run the body")
}

// parentCoverDir is the directory in which this test binary writes its coverage counters, empty when the run has no
// coverage.
func parentCoverDir() string {
	if flagValue := flag.Lookup("test.gocoverdir"); flagValue != nil {
		return flagValue.Value.String()
	}

	return ""
}

// skipped tells whether the output of the child says that the top-level test function skipped, and why: the verbose
// output prints the reason (the log lines of the test: the first line of each message has the file and line, the
// following lines of a multiline message are only indented) just before the "--- SKIP" line of the test.
func skipped(output, function string) (string, bool) {
	lines := strings.Split(output, "\n")
	header := "--- SKIP: " + function + " "

	for i, line := range lines {
		if !strings.HasPrefix(line, header) {
			continue
		}

		var reasons []string

		for j := i - 1; j >= 0 && logLine(lines[j]); j-- {
			text := strings.TrimPrefix(lines[j], continuationIndent)
			if match := skipReason.FindStringSubmatch(lines[j]); match != nil {
				text = match[1]
			}

			reasons = append([]string{text}, reasons...)
		}

		return "the child skipped: " + strings.Join(reasons, "\n"), true
	}

	return "", false
}

// continuationIndent is the indent of the lines after the first line of a multiline log message.
const continuationIndent = "        "

// logLine tells if the line is a line of the log output of a test: indented, and not the line of a test or a subtest.
func logLine(line string) bool {
	return strings.HasPrefix(line, "    ") && !strings.HasPrefix(strings.TrimSpace(line), "--- ") &&
		!strings.HasPrefix(strings.TrimSpace(line), "=== ")
}
