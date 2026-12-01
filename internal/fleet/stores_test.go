package fleet_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	dirMode  = 0o750
	fileMode = 0o600
)

// openFile is the store of a directory that the relay reads: a file is written aside and renamed, so that the relay
// never reads half of it.
func openFile(t *testing.T) *fleetStore {
	t.Helper()

	dir := t.TempDir()

	return &fleetStore{
		connection: fmt.Sprintf("{type: file, path: %q}", dir),
		put: func(_ context.Context, key string, data []byte) error {
			full := filepath.Join(dir, filepath.FromSlash(key))

			err := os.MkdirAll(filepath.Dir(full), dirMode)
			if err != nil {
				return fmt.Errorf("mkdir: %w", err)
			}

			tmp := full + ".tmp"

			err = os.WriteFile(tmp, data, fileMode)
			if err != nil {
				return fmt.Errorf("write: %w", err)
			}

			err = os.Rename(tmp, full)
			if err != nil {
				return fmt.Errorf("rename: %w", err)
			}

			return nil
		},
		remove: func(_ context.Context, key string) error {
			err := os.Remove(filepath.Join(dir, filepath.FromSlash(key)))
			if err != nil {
				return fmt.Errorf("remove: %w", err)
			}

			return nil
		},
	}
}

// The fleet on the store kinds that can be a flag source and need no container: the same scenario, the same assertions
// (runFleet). The test does not run in parallel: it counts the goroutines of the process before and after the run. The
// S3 store has its own test on the emulator. (The HTTP, Google Cloud Storage and Azure stores are not flag sources.)

// TestFleet_FileStore runs the fleet on a directory.
func TestFleet_FileStore(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	store := openFile(t)

	require.Contains(t, store.connection, "type: file")
	runFleet(t, store)
}
