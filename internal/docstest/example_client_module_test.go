package docstest_test

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const exampleClientBound = 4 * time.Minute

// The client of the full example is a Go module of its own, so the test commands of the repository, which list the
// packages of the root module, never reach it. This test runs its checks from here: vet, its own tests, and tidy, which
// fails when go.mod or go.sum of the module has drifted. A failure shows the output of the command. The commands need
// the module proxy or a filled module cache, as the client run of TestFullExampleRunsAsWritten does.
func TestExampleClientModule(t *testing.T) {
	t.Parallel()

	dir, err := filepath.Abs(filepath.Join(exampleDir, "client"))
	require.NoError(t, err)

	tests := []struct {
		name string
		args []string
	}{
		{name: "vet", args: []string{"vet", "./..."}},
		{name: "test", args: []string{"test", "-count=1", "./..."}},
		{name: "tidy", args: []string{"mod", "tidy", "-diff"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), exampleClientBound)
			defer cancel()

			var out bytes.Buffer

			cmd := exec.CommandContext(ctx, "go", tt.args...)
			cmd.Dir = dir

			cmd.Env = append(os.Environ(), "GOWORK=off")
			cmd.Stdout, cmd.Stderr = &out, &out
			cmd.WaitDelay = pipeWait

			runErr := cmd.Run()
			require.NoError(t, runErr, "go %v in examples/full/client failed:\n%s", tt.args, out.String())
		})
	}
}
