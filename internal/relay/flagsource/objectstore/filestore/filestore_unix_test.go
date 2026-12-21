//go:build unix

package filestore_test

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/filestore"
)

// wait is the bound of every wait of a test: a missing event fails the test instead of hanging it.
const wait = 10 * time.Second

// getBounded runs Get and fails the test when it does not return: a refused file must never block.
func getBounded(t *testing.T, store *filestore.Store, key string, unblock func()) error {
	t.Helper()

	done := make(chan error, 1)

	go func() {
		_, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 10})
		done <- err
	}()

	select {
	case err := <-done:
		return err
	case <-time.After(wait):
		unblock()

		require.FailNow(t, "Get blocked on an irregular file")

		return nil
	}
}

func TestFileStore_FIFOIsRefusedWithoutBlocking(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	fifo := filepath.Join(dir, "pipe")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))

	err := getBounded(t, newFileStoreAt(t, dir), "pipe", func() {
		// a writer ends the wait of a blocked open
		file, openErr := os.OpenFile(fifo, os.O_RDWR, 0)
		if openErr == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = file.Close()
		}
	})

	wantDenied(t, err, filestore.ErrNotRegular)
}

func TestFileStore_SocketIsRefused(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "sock")

	if len(path) > 100 {
		t.Skipf("the temporary directory path is too long for a unix socket (%d bytes)", len(path))
	}

	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "unix", path)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = listener.Close() }()

	err = getBounded(t, newFileStoreAt(t, dir), "sock", func() {})
	wantDenied(t, err, filestore.ErrNotRegular) // ENXIO on Linux, EOPNOTSUPP on macOS and the BSDs
}

// TestFileStore_FIFOInPlaceOfTheRootDoesNotBlock: the directory the store was built on is swapped for a FIFO
// with no writer. Opening it would wait for a writer for ever; the store refuses it as a root that is not there
// (a retryable error with ErrRootUnavailable) and the next Get works when a directory is back.
func TestFileStore_FIFOInPlaceOfTheRootDoesNotBlock(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	root := filepath.Join(base, "root")
	writeTree(t, root, map[string]string{fileA: "content"})

	store := newFileStoreAt(t, root)
	require.NoError(t, os.Rename(root, filepath.Join(base, "moved")))
	require.NoError(t, syscall.Mkfifo(root, 0o600))

	err := getBounded(t, store, fileA, func() {
		file, openErr := os.OpenFile(root, os.O_RDWR, 0)
		if openErr == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = file.Close()
		}
	})

	var fetchErr *objectstore.FetchError

	require.ErrorAs(t, err, &fetchErr)
	assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
	assert.True(t, fetchErr.Retryable)
	require.ErrorIs(t, err, filestore.ErrRootUnavailable)

	// the directory is back
	require.NoError(t, os.Remove(root))
	writeTree(t, root, map[string]string{fileA: "content again"})

	assert.Equal(t, []byte("content again"), mustGetFile(t, store, fileA, "").Bytes)
}

// TestFileStore_Get_SocketOpenErrors: opening a socket fails with ENXIO on Linux and with EOPNOTSUPP on macOS and
// the BSDs; both are a file that is not regular, and neither is retried as a transient error.
func TestFileStore_Get_SocketOpenErrors(t *testing.T) {
	t.Parallel()

	for _, errno := range []syscall.Errno{syscall.ENXIO, syscall.EOPNOTSUPP} {
		t.Run(errno.Error(), func(t *testing.T) {
			t.Parallel()

			store := scriptedStore(
				t,
				func() (filestore.File, error) { return filestore.File{}, pathErr(errno) },
			)

			_, got := store.Get(t.Context(), objectstore.GetRequest{Key: "dir/object.json", Limit: 10})

			fetchErr, ok := errors.AsType[*objectstore.FetchError](got)
			require.True(t, ok, "%T", got)
			assert.Equal(t, objectstore.ReasonDenied, fetchErr.Reason)
			assert.False(t, fetchErr.Retryable)
			require.ErrorIs(t, got, filestore.ErrNotRegular)
			assert.ErrorIs(t, got, errno)
		})
	}
}
