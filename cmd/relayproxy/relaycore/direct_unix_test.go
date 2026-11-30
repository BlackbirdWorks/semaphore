//go:build unix

package relaycore_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A restart while the directory cannot be read serves the state of the last run.
func TestE2E_DirectFilesRestart(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	state := t.TempDir()

	runDirectRestart(t, &directRestart{
		store: &directStore{
			env: map[string]string{}, put: filePut(t, dir),
			doc: "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
				directTail("    - {connection: src, prefix: flagsets/}\n", state),
		},
		down: func() { require.NoError(t, os.Chmod(filepath.Join(dir, "flagsets"), 0o000)) },
		up:   func() { require.NoError(t, os.Chmod(filepath.Join(dir, "flagsets"), 0o750)) },
	})
}
