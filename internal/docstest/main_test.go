package docstest_test

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// buildBinaries builds the relay and the CLI, together, into a directory of the test, and returns that directory; it
// fails the test when the build fails. Every test that runs a page has binaries of its own, so that tests that run
// together never write onto the same path. The build uses the flags of the test binary (the race detector when the
// tests run with it), so that it finds the packages in the build cache that the test build filled; it only links. A
// package whose tests run no page builds nothing, and the build is bounded by the deadline of the package, not by a
// constant that a cold build cache can exceed.
func buildBinaries(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()

	var group sync.WaitGroup

	errs := make([]error, 2)

	for i, target := range [][2]string{{"semaphore", "./cmd/relayproxy"}, {"semaphore-cli", "./cmd/cli"}} {
		group.Go(func() {
			args := []string{"build"}
			if raceBuild {
				args = append(args, "-race")
			}

			args = append(args, "-o", filepath.Join(dir, target[0]), target[1])

			cmd := exec.CommandContext(context.Background(), "go", args...)
			cmd.Dir = "../.."

			out, err := cmd.CombinedOutput()
			if err != nil {
				errs[i] = fmt.Errorf("build %s: %w\n%s", target[1], err, out)
			}
		})
	}

	group.Wait()
	require.NoError(t, errors.Join(errs...))

	return dir
}
