//go:build unix

package atomicfile_test

import (
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/atomicfile"
)

// fifoIsFed writes to a named pipe through the package and reads it back: the pipe stays a pipe.
func fifoIsFed(t *testing.T) {
	t.Helper()

	if runtime.GOOS != "linux" {
		t.Skip("FIFO test runs on Linux")
	}

	path := filepath.Join(t.TempDir(), "pipe")
	require.NoError(t, syscall.Mkfifo(path, 0o600))

	read := make(chan []byte, 1)

	go func() {
		got, err := os.ReadFile(path)
		assert.NoError(t, err)

		read <- got
	}()

	require.NoError(t, atomicfile.Write(path, []byte("fed"), 0o600))
	assert.Equal(t, "fed", string(<-read))

	info, err := os.Lstat(path)
	require.NoError(t, err)
	assert.NotZero(t, info.Mode()&os.ModeNamedPipe)
}
