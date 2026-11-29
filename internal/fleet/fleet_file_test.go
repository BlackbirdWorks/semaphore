package fleet_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/filepublish"
)

// TestFleet_FileStore runs the fleet on a directory: no emulator is needed. It does not run in parallel: it counts the
// goroutines of the process before and after the run.
func TestFleet_FileStore(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	dir := t.TempDir()

	store, err := filepublish.New(dir)
	require.NoError(t, err)

	runFleet(t, &fleetStore{
		api:        store,
		connection: fmt.Sprintf("{type: file, path: %q}", dir),
		bucket:     "fleet",
	})
}
