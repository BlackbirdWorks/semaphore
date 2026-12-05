package childtest_test

import (
	"bytes"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/childtest"
)

const (
	// outerEnv makes the fixture run, in a process that TestRun starts: it holds what the child is to do.
	outerEnv = "SEMAPHORE_CHILDTEST_OUTER"
	// innerEnv marks the child of the fixture.
	innerEnv = "SEMAPHORE_CHILDTEST_INNER"

	modePass  = "pass"
	modeSkip  = "skip"
	modeFail  = "fail"
	modePanic = "panic"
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
	}
}

// What the child does is what the parent does: a pass is a pass, a skip is a skip with the reason of the child, a
// failure and a panic are failures with the output of the child.
func TestRun_ReportsWhatTheChildDid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mode       string
		wantOutput []string
		wantAbsent []string
		wantFailed bool
	}{
		{name: "pass", mode: modePass, wantOutput: []string{"--- PASS: TestFixture"}},
		{
			name: "skip", mode: modeSkip,
			wantOutput: []string{"--- SKIP: TestFixture", "the child skipped: the body cannot run here"},
			wantAbsent: []string{"--- PASS: TestFixture"},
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

			cmd := exec.CommandContext(t.Context(), "/proc/self/exe", "-test.run=^TestFixture$", "-test.v")
			cmd.Env = append(os.Environ(), outerEnv+"="+tt.mode, "GOCOVERDIR="+t.TempDir())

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
