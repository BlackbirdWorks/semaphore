//go:build unix

package relaycore_test

import (
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

// A restart while the directory cannot be read serves the state of the last run.
func TestE2E_FlagSourcesFilesRestart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		state := t.TempDir()

		runFlagsRestart(t, &flagsRestart{
			store: &flagStore{
				env: map[string]string{}, put: filePut(t, dir),
				doc: "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
					quietTail("    - {connection: src, prefix: flagsets/}\n", state),
				bubble: true,
			},
			down: func() { require.NoError(t, os.Chmod(filepath.Join(dir, "flagsets"), 0o000)) },
			up:   func() { require.NoError(t, os.Chmod(filepath.Join(dir, "flagsets"), 0o750)) },
		})
	})
}
