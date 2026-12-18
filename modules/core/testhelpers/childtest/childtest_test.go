package childtest_test

import (
	"bytes"
	"flag"
	"os"
	"os/exec"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/childtest"
)

const (
	passLine = "--- PASS: TestFixture"

	// outerEnv makes the fixture run, in a process that TestRun starts: it holds what the child is to do.
	outerEnv = "SEMAPHORE_CHILDTEST_OUTER"
	// innerEnv marks the child of the fixture.
	innerEnv = "SEMAPHORE_CHILDTEST_INNER"

	modePass  = "pass"
	modeSkip  = "skip"
	modeFail  = "fail"
	modePanic = "panic"
	// modeMultilineSkip skips with a reason of three lines.
	modeMultilineSkip = "multiline-skip"
	// modeExit ends the child with status 0 before the test reports anything.
	modeExit = "exit"
	// modeCoverDir fails the child unless it was given a coverage directory other than the one that wantCoverDirEnv names.
	modeCoverDir = "coverdir"

	// wantCoverDirEnv is the directory that the parent of the fixture was given for its coverage files.
	wantCoverDirEnv = "SEMAPHORE_CHILDTEST_COVERDIR"
)

// TestFixture is the test that [childtest.Run] runs again. It does nothing unless TestRun starts it: it then runs
// Run (the parent), and in the child of that it does what outerEnv says.
func TestFixture(t *testing.T) {
	t.Parallel()

	mode := os.Getenv(outerEnv)
	if mode == "" {
		return
	}

	if os.Getenv(innerEnv) == "" {
		childtest.Run(t, innerEnv+"=1")

		return
	}

	switch mode {
	case modeSkip:
		t.Skip("the body cannot run here")
	case modeFail:
		require.Fail(t, "the body failed")
	case modePanic:
		panic("the body panicked")
	case modeMultilineSkip:
		t.Skip("first line of the reason\nsecond line\nthird line")
	case modeExit:
		// exit_group with status 0: the process ends before the test reports anything
		exitGroup(t)
	case modeCoverDir:
		got := flag.Lookup("test.gocoverdir").Value.String()

		if os.Getenv(wantCoverDirEnv) == "" {
			require.Empty(t, got, "a run without coverage gives the child no coverage directory")

			return
		}

		require.NotEmpty(t, got)
		require.NotEqual(t, os.Getenv(wantCoverDirEnv), got,
			"the child writes its coverage files in a directory of its own")
		require.Equal(t, got, os.Getenv("GOCOVERDIR"))
	}
}

// What the child does is what the parent does: a pass is a pass, a skip is a skip with the reason of the child, a
// failure and a panic are failures with the output of the child.
func TestRun_ReportsWhatTheChildDid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		mode string
		// coverDir is the coverage directory that the process of the parent is given: the child must get another.
		coverDir   string
		wantOutput []string
		wantAbsent []string
		wantFailed bool
	}{
		{name: "pass", mode: modePass, wantOutput: []string{passLine}},
		{
			name: "skip", mode: modeSkip,
			wantOutput: []string{"--- SKIP: TestFixture", "the child skipped: the body cannot run here"},
			wantAbsent: []string{passLine},
		},
		{
			name: "multiline skip",
			mode: modeMultilineSkip,
			wantOutput: []string{
				"the child skipped: first line of the reason\n        second line\n        third line",
			},
		},
		{
			name: "exit with no report", mode: modeExit, wantFailed: true,
			wantOutput: []string{"did not run the body"}, wantAbsent: []string{"\n" + passLine},
		},
		{
			name: "the coverage directory of the parent", mode: modeCoverDir,
			wantOutput: []string{passLine}, coverDir: "set",
		},
		{
			name: "fail", mode: modeFail, wantFailed: true,
			wantOutput: []string{"--- FAIL: TestFixture", "the body failed"},
		},
		{
			name: "panic", mode: modePanic, wantFailed: true,
			wantOutput: []string{"--- FAIL: TestFixture", "the body panicked"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.mode == modeExit && !exitGroupExists {
				t.Skip("a raw exit_group call exists on Linux only")
			}

			self, exeErr := os.Executable()
			require.NoError(t, exeErr)

			cmd := exec.CommandContext(t.Context(), self, "-test.run=^TestFixture$", "-test.v")
			cmd.Env = append(os.Environ(), outerEnv+"="+tt.mode, "GOCOVERDIR="+t.TempDir())

			// only a binary built with coverage takes the flag: without it the row checks that the child gets none
			if tt.coverDir != "" && testing.CoverMode() != "" {
				dir := t.TempDir()
				cmd.Args = append(cmd.Args, "-test.gocoverdir="+dir)
				cmd.Env = append(cmd.Env, wantCoverDirEnv+"="+dir)
			}

			var out bytes.Buffer

			cmd.Stdout, cmd.Stderr = &out, &out
			err := cmd.Run()

			if tt.wantFailed {
				require.Error(t, err)
			} else {
				require.NoError(t, err, out.String())
			}

			for _, want := range tt.wantOutput {
				assert.Contains(t, out.String(), want)
			}

			for _, absent := range tt.wantAbsent {
				assert.NotContains(t, out.String(), absent)
			}
		})
	}
}

// TestParallelChildren_UnderCoverage starts many children at once. Under coverage they all end together: each must
// exit 0 and the parent must not lose a coverage file (the children used to share one directory, and their rename of
// the one meta-data file failed now and then).
func TestParallelChildren_UnderCoverage(t *testing.T) {
	t.Parallel()

	if os.Getenv(innerEnv) != "" {
		return
	}

	for i := range 32 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()

			childtest.Run(t, innerEnv+"=1")
		})
	}
}
