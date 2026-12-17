package atomicfile_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/atomicfile"
)

func names(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	out := make([]string, len(entries))
	for i, entry := range entries {
		out[i] = entry.Name()
	}

	return out
}

func TestWrite(t *testing.T) {
	t.Parallel()

	t.Run("a new file has the mode and no temporary file stays", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		path := filepath.Join(dir, "out.json")

		require.NoError(t, atomicfile.Write(path, []byte("new"), 0o600))

		got, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, "new", string(got))

		info, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		assert.Equal(t, []string{"out.json"}, names(t, dir))
	})

	t.Run("an existing file is replaced and takes the mode", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		path := filepath.Join(dir, "out.json")
		require.NoError(t, os.WriteFile(path, []byte("old"), 0o644))

		require.NoError(t, atomicfile.Write(path, []byte("new"), 0o600))

		got, _ := os.ReadFile(path)
		assert.Equal(t, "new", string(got))

		info, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	})

	t.Run("a failure leaves the target and no temporary file", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		path := filepath.Join(dir, "out")
		require.NoError(t, os.Mkdir(path, 0o700)) // a directory cannot be replaced by a file

		err := atomicfile.Write(path, []byte("new"), 0o600)
		require.Error(t, err)

		info, statErr := os.Stat(path)
		require.NoError(t, statErr)
		assert.True(t, info.IsDir())
		assert.Equal(t, []string{"out"}, names(t, dir))
	})

	t.Run("a missing directory is an error", func(t *testing.T) {
		t.Parallel()

		err := atomicfile.Write(filepath.Join(t.TempDir(), "missing", "out"), []byte("x"), 0o600)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("a symbolic link is replaced, not written through", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		target := filepath.Join(dir, "target")
		link := filepath.Join(dir, "link")

		require.NoError(t, os.WriteFile(target, []byte("old"), 0o600))
		require.NoError(t, os.Symlink(target, link))
		require.NoError(t, atomicfile.Write(link, []byte("new"), 0o600))

		got, _ := os.ReadFile(target)
		assert.Equal(t, "old", string(got), "the file the link pointed to is untouched")

		info, err := os.Lstat(link)
		require.NoError(t, err)
		assert.True(t, info.Mode().IsRegular(), "the link is now a regular file")
	})
}
