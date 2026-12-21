// Package childtest runs the test that calls it again in a new process of the same test binary, for the helpers that
// need a process of their own (a zone, a clock that a test drives): [Run] reports what the child did as the parent
// test, a pass, a skip with the reason of the child, or a failure with the output of the child.
package childtest

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers"
)

// continuationIndent is the indent of the lines after the first line of a multiline log message.
const continuationIndent = "        "

// skipReason matches a log line of a test in the verbose output: the file and line, then the text.
var skipReason = regexp.MustCompile(`^\s+\S+\.go:\d+: ?(.*)$`)

// Run runs the top-level test of t again in a new process, with env added to the environment (the marker that tells
// the child to run the body, and what the body needs). The child fails: the parent fails with its output. The child
// skips: the parent skips with the reason of the child (a body that skipped proved nothing, and a pass would hide it).
func Run(t *testing.T, env ...string) {
	t.Helper()

	function, _, _ := strings.Cut(t.Name(), "/")

	exe, err := selfPath()
	require.NoError(t, err)

	cmd := command(t.Context(), exe)
	cmd.Args = append(cmd.Args, "-test.run=^"+regexp.QuoteMeta(function)+"$", "-test.v")
	coverDir := t.TempDir()
	parentDir := parentCoverDir()

	if parentDir != "" {
		// inside the directory of the parent, so that a rename moves a file of the child
		coverDir, err = childCoverDir(parentDir)
		require.NoError(t, err)

		t.Cleanup(func() { require.NoError(t, os.RemoveAll(coverDir)) })
	}

	// a run with coverage gives the child a directory of its own for its coverage files, and the parent moves them
	// into its directory when the child has ended: go test merges what the children wrote into the profile. The
	// directory cannot be shared: every process of a binary writes the same meta-data file (covmeta.<hash>) by a
	// temporary file and a rename, and two children that end together can lose the temporary file of each other
	// (the rename fails and the child exits with status 2 after its test passed). The child gets no profile file of
	// its own, so it never overwrites the one of the parent.
	if parentDir != "" {
		cmd.Args = append(cmd.Args, "-test.gocoverdir="+coverDir)
	}

	cmd.Env = append(append(os.Environ(), env...), "GOCOVERDIR="+coverDir)

	var out bytes.Buffer

	cmd.Stdout, cmd.Stderr = &out, &out
	runErr := cmd.Run()

	if parentDir != "" {
		require.NoError(t, mergeCoverage(coverDir, parentDir), "the coverage of the child is lost")
	}

	testhelpers.LogError(t, runErr, out.String())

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

// logLine tells if the line is a line of the log output of a test: indented, and not the line of a test or a subtest.
func logLine(line string) bool {
	return strings.HasPrefix(line, "    ") && !strings.HasPrefix(strings.TrimSpace(line), "--- ") &&
		!strings.HasPrefix(strings.TrimSpace(line), "=== ")
}

// childCoverDir makes the directory of a child inside the coverage directory of the parent.
func childCoverDir(parent string) (string, error) {
	dir, err := os.MkdirTemp(parent, "tmp.child.")
	if err != nil {
		return "", fmt.Errorf("making the coverage directory of the child: %w", err)
	}

	return dir, nil
}

// mergeCoverage moves the coverage files that a child wrote in from into its parent directory (from is a directory
// inside it, so a rename is a move and go test never sees a part of a file): the counter files (covcounters.*) have a
// name that no other process has, the meta-data file (covmeta.*) has the same name and the same content in every
// process of the binary, so the file of another child (or of the parent) with the same name is replaced by an
// identical one.
func mergeCoverage(from, parent string) error {
	entries, err := os.ReadDir(from)
	if err != nil {
		return fmt.Errorf("reading the coverage directory of the child: %w", err)
	}

	for _, entry := range entries {
		name := entry.Name()
		isCoverage := strings.HasPrefix(name, "covcounters.") || strings.HasPrefix(name, "covmeta.")

		if entry.IsDir() || !isCoverage {
			continue
		}

		err = os.Rename(filepath.Join(from, name), filepath.Join(parent, name))
		if err != nil {
			return fmt.Errorf("moving coverage file %s: %w", name, err)
		}
	}

	return nil
}

// command is a command that starts the executable at path exe. exe is only the path of the running test binary
// ("/proc/self/exe" or [os.Executable]), never input from outside. The helper exists because gosec G204 flags a command
// name that is not a constant at the call, and this value is not attacker-controlled.
func command(ctx context.Context, exe string) *exec.Cmd {
	return exec.CommandContext(ctx, exe)
}
