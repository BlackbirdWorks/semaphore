package atomicfile_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/atomicfile"
)

const outName = "out"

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

	for _, tt := range []struct {
		name     string
		filename string
		initMode os.FileMode
		fallback os.FileMode
	}{
		{
			name:     "an existing file is replaced and keeps its mode",
			filename: "out.json",
			initMode: 0o644,
			fallback: 0o600,
		},
		{
			name:     "overwriting a restrictive file keeps its mode with permissive fallback",
			filename: "secret.json",
			initMode: 0o600,
			fallback: 0o644,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			path := filepath.Join(dir, tt.filename)
			require.NoError(t, os.WriteFile(path, []byte("old"), tt.initMode))
			require.NoError(t, os.Chmod(path, tt.initMode)) // the umask does not decide the fixture mode

			require.NoError(t, atomicfile.Write(path, []byte("new"), tt.fallback))

			got, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, "new", string(got))

			info, err := os.Stat(path)
			require.NoError(t, err)
			assert.Equal(t, tt.initMode, info.Mode().Perm())
			assert.Equal(t, []string{tt.filename}, names(t, dir))
		})
	}

	t.Run("a failure leaves the target and no temporary file", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		path := filepath.Join(dir, outName)
		require.NoError(t, os.Mkdir(path, 0o700)) // a directory cannot be replaced by a file

		err := atomicfile.Write(path, []byte("new"), 0o600)
		require.Error(t, err)

		info, statErr := os.Stat(path)
		require.NoError(t, statErr)
		assert.True(t, info.IsDir())
		assert.Equal(t, []string{outName}, names(t, dir))
	})

	t.Run("a missing directory is an error", func(t *testing.T) {
		t.Parallel()

		err := atomicfile.Write(filepath.Join(t.TempDir(), "missing", outName), []byte("x"), 0o600)
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("a symbolic link is written through and stays a link", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		target := filepath.Join(dir, "real")
		link := filepath.Join(dir, "link")

		require.NoError(t, os.WriteFile(target, []byte("old"), 0o644))
		require.NoError(t, os.Symlink(target, link))
		require.NoError(t, atomicfile.Write(link, []byte("new"), 0o600))

		got, err := os.ReadFile(target)
		require.NoError(t, err)
		assert.Equal(t, "new", string(got), "the file the link points to is replaced")

		info, err := os.Lstat(link)
		require.NoError(t, err)
		assert.NotZero(t, info.Mode()&os.ModeSymlink, "the link is still a link")
		assert.Len(t, names(t, dir), 2)
	})

	t.Run("a writable file in a directory that cannot take a new file is written in place", func(t *testing.T) {
		t.Parallel()

		if os.Geteuid() == 0 {
			t.Skip("root writes to a read-only directory")
		}

		dir := t.TempDir()
		path := filepath.Join(dir, outName)
		require.NoError(t, os.WriteFile(path, []byte("old"), 0o644))
		require.NoError(t, os.Chmod(dir, 0o500))
		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

		require.NoError(t, atomicfile.Write(path, []byte("new"), 0o600))

		got, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, "new", string(got))

		missing := atomicfile.Write(filepath.Join(dir, "none"), []byte("x"), 0o600)
		require.ErrorIs(t, missing, os.ErrPermission, "a new file in that directory is still refused")
	})

	t.Run("a FIFO is fed and stays a FIFO", func(t *testing.T) {
		t.Parallel()

		fifoIsFed(t)
	})

	t.Run("a dangling link keeps the link and creates its target", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		target, link := filepath.Join(dir, "missing.json"), filepath.Join(dir, "link")
		require.NoError(t, os.Symlink(target, link))

		require.NoError(t, atomicfile.Write(link, []byte("new"), 0o600))

		got, err := os.ReadFile(target)
		require.NoError(t, err)
		assert.Equal(t, "new", string(got))

		info, err := os.Lstat(link)
		require.NoError(t, err)
		assert.NotZero(t, info.Mode()&os.ModeSymlink)
	})

	t.Run("a name of 255 bytes is written", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		name := strings.Repeat("s", 250) + ".json"

		require.NoError(t, atomicfile.Write(filepath.Join(dir, name), []byte("new"), 0o600))
		require.NoError(t, atomicfile.Write(filepath.Join(dir, name), []byte("newer"), 0o600))

		got, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		assert.Equal(t, "newer", string(got))
		assert.Equal(t, []string{name}, names(t, dir))
	})

	t.Run("a temporary file of a killed writer is removed after an hour, a younger one stays", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		path := filepath.Join(dir, outName)
		stale := filepath.Join(dir, ".out.tmp-123-0123abcd")
		fresh := filepath.Join(dir, ".out.tmp-124-4567cdef")
		other := filepath.Join(dir, ".other.tmp-123-0123abcd")
		wider := filepath.Join(dir, ".out.tmp-notours")

		//idioms:allow wallclock: compares file mtime against real OS filesystem clock
		old := time.Now().Add(-2 * time.Hour)

		for _, name := range []string{stale, fresh, other, wider} {
			require.NoError(t, os.WriteFile(name, []byte("x"), 0o600))
		}

		for _, name := range []string{stale, other, wider} {
			require.NoError(t, os.Chtimes(name, old, old))
		}

		require.NoError(t, atomicfile.Write(path, []byte("new"), 0o600))

		assert.ElementsMatch(t, []string{outName, filepath.Base(fresh), filepath.Base(other), filepath.Base(wider)},
			names(t, dir))
	})

	t.Run("concurrent writers leave one complete output and no temporary file", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		path := filepath.Join(dir, outName)
		first, second := []byte(strings.Repeat("a", 1<<16)), []byte(strings.Repeat("b", 1<<16))

		for range 20 {
			var wg sync.WaitGroup

			for _, data := range [][]byte{first, second} {
				wg.Go(func() { assert.NoError(t, atomicfile.Write(path, data, 0o600)) })
			}

			wg.Wait()

			got, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(got, first) || bytes.Equal(got, second), "one complete output")
			assert.Equal(t, []string{outName}, names(t, dir))
		}
	})
}
