package docstest_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// buildTimeout bounds the build of the two binaries that the page tests run. It is spent once for the package, in
// TestMain, not once per page: a cold build cache needs about 90 seconds on four cores, and the whole package took
// under five minutes in CI. The sum of buildTimeout and e2eTimeout stays below the ten minutes that go test gives a
// package when the task sets no -timeout.
const buildTimeout = 4 * time.Minute

// TestMain builds the relay and the CLI once and puts them first on PATH, where the page tests find them.
// The file-store page runs in the unit shards too, so the build is not limited to the docker tag.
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

	ctx, cancel := context.WithTimeout(context.Background(), buildTimeout)
	defer cancel()

	for name, pkg := range map[string]string{"semaphore": "./cmd/relayproxy", "semaphore-cli": "./cmd/cli"} {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(bin, name), pkg)
		cmd.Dir = "../.."

		out, buildErr := cmd.CombinedOutput()
		if buildErr != nil {
			fmt.Fprintf(os.Stderr, "build %s: %v\n%s", pkg, buildErr, out)

			return 1
		}
	}

	err = os.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)

		return 1
	}

	return m.Run()
}
