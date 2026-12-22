package api

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
)

// unixSocketRenameName is the name of the socket inside its private directory, before it is moved into place.
const unixSocketRenameName = "s"

// ErrNotASocket is wrapped by the error of [ListenUnix] when the path exists and is not a socket. The file is left
// alone: the relay never removes a regular file or a directory.
var ErrNotASocket = errors.New("the path exists and is not a socket")

var errNotUnixListener = errors.New("the listener is not a unix listener")

// socketListener removes the socket file when it is closed.
type socketListener struct {
	*net.UnixListener

	// placed is the file this listener put at path: Close removes only that file.
	placed os.FileInfo
	path   string
}

// ListenUnix binds a unix socket at path with the permission bits mode and returns its listener.
//
// A stale socket at path (a socket file left by a process that did not clean up) is removed first. Anything else at
// path, a regular file or a directory, is not touched and ErrNotASocket is returned.
//
// The mode is applied before the socket can be reached under path: the socket is bound inside a private directory
// (0700) next to path, given its mode there, and then renamed to path, so no client ever sees it with the mode that
// the umask of the process would give. The listener removes the file at path when it is closed, if it is still a
// socket.
func ListenUnix(ctx context.Context, path string, mode fs.FileMode) (net.Listener, error) {
	err := removeStaleSocket(path)
	if err != nil {
		return nil, err
	}

	dir, err := os.MkdirTemp(filepath.Dir(path), ".s")
	if err != nil {
		return nil, fmt.Errorf("create the directory of the unix socket: %w", err)
	}

	//nolint:errcheck // best-effort temp file/directory cleanup
	defer func() { _ = os.RemoveAll(dir) }()

	staging := filepath.Join(dir, unixSocketRenameName)

	listener, err := (&net.ListenConfig{}).Listen(ctx, "unix", staging)
	if err != nil {
		return nil, fmt.Errorf("listen on the unix socket %s: %w", path, err)
	}

	unixListener, ok := listener.(*net.UnixListener)
	if !ok {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = listener.Close()

		return nil, fmt.Errorf("listen on the unix socket %s: %w", path, errNotUnixListener)
	}

	// the listener must not unlink the staging path, it is gone by then: the file at path is removed by Close below
	unixListener.SetUnlinkOnClose(false)

	err = os.Chmod(staging, mode.Perm())
	if err == nil {
		err = os.Rename(staging, path)
	}

	if err != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = unixListener.Close()

		return nil, fmt.Errorf("place the unix socket at %s: %w", path, err)
	}

	placed, err := os.Lstat(path)
	if err != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = unixListener.Close()

		return nil, fmt.Errorf("inspect the unix socket %s: %w", path, err)
	}

	return &socketListener{UnixListener: unixListener, path: path, placed: placed}, nil
}

// removeStaleSocket removes the socket at path. It reports ErrNotASocket for any other file type.
func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)

	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("inspect the unix socket path %s: %w", path, err)
	case info.Mode().Type() != fs.ModeSocket:
		return fmt.Errorf("unix socket %s: %w", path, ErrNotASocket)
	}

	err = os.Remove(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove the stale unix socket %s: %w", path, err)
	}

	return nil
}

// Close closes the listener and removes the socket file, when it is still the socket this listener created: a socket
// that another listener bound at the same path is left alone.
func (l *socketListener) Close() error {
	closeErr := l.UnixListener.Close()

	info, statErr := os.Lstat(l.path)
	if statErr == nil && info.Mode().Type() == fs.ModeSocket && os.SameFile(l.placed, info) {
		//nolint:errcheck // best-effort temp file/directory cleanup
		_ = os.Remove(l.path)
	}

	if closeErr != nil {
		return fmt.Errorf("close the unix socket %s: %w", l.path, closeErr)
	}

	return nil
}
