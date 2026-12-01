package docstest_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestMain makes the directory of the binaries that the page tests run and puts it first on PATH. The binaries are
// built by the first test that runs a page ([buildBinaries]), not here: a package whose tests run no page builds
// nothing, and the build is bounded by the deadline of the package, not by a constant that a cold build cache can
// exceed (in CI the build shares the machine with the compiles of the other packages, and a fixed four minutes ended
// before the second binary was built).
func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	bin, err := os.MkdirTemp("", "docstest-bin")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)

		return 1
	}

	defer os.RemoveAll(bin)

	err = os.Setenv(binEnv, bin)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)

		return 1
	}

	err = os.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)

		return 1
	}

	return m.Run()
}

// binEnv names the variable that holds the directory of the binaries.
const binEnv = "DOCSTEST_BIN"

// buildBinaries builds the relay and the CLI, together, and fails the test when that fails. The build uses the flags
// of the test binary (the race detector when the tests run with it), so that it finds the packages in the build cache
// that the test build filled; a second call finds all of it there and only links.
func buildBinaries(t *testing.T) {
	t.Helper()

	var group sync.WaitGroup

	errs := make([]error, 2)

	for i, target := range [][2]string{{"semaphore", "./cmd/relayproxy"}, {"semaphore-cli", "./cmd/cli"}} {
		group.Go(func() {
			args := []string{"build"}
			if raceBuild {
				args = append(args, "-race")
			}

			args = append(args, "-o", filepath.Join(os.Getenv(binEnv), target[0]), target[1])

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
}
