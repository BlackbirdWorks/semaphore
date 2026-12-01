package manifestreader_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// escapeText is the text of the error [os.Root] returns for a path that leaves the root. The store recognises an
// escape by it; TestFileStore_ContainmentAndSymlinks pins it against the real [os.Root].
const escapeText = "path escapes from parent"

var errEscaped = errors.New(escapeText)

// Keys that more than two tests of the package use.
const (
	keyParentInside = "a/../b"
	keyBackslash    = "a\\b"
)

// scriptedFS is a file system whose open returns what the test says.
type scriptedFS struct {
	open func() (manifestreader.File, error)
}

func (s scriptedFS) OpenFile(string, string) (manifestreader.File, error) { return s.open() }

// regularFile is the File of a scripted file: a regular file of the size it says.
func regularFile(file *scriptedFile) manifestreader.File {
	return manifestreader.File{ReadSeekCloser: file, Stater: file}
}

// scriptedFile is a regular file that serves data in pieces of at most piece bytes and counts what it served,
// over all passes. after runs once the first piece was served; failAt makes the read that would pass that offset
// fail with errDisk. size is what Stat reports.
type scriptedFile struct {
	after  func()
	data   []byte
	pos    int
	served int
	piece  int
	failAt int
	size   int64
}

func (f *scriptedFile) Read(buf []byte) (int, error) {
	if f.failAt > 0 && f.pos >= f.failAt {
		return 0, errDisk
	}

	if f.pos >= len(f.data) {
		return 0, io.EOF
	}

	count := min(len(buf), f.piece, len(f.data)-f.pos)
	copy(buf, f.data[f.pos:f.pos+count])
	f.pos += count
	f.served += count

	if f.after != nil {
		f.after()
		f.after = nil
	}

	return count, nil
}

func (f *scriptedFile) Seek(offset int64, whence int) (int64, error) {
	if offset != 0 || whence != io.SeekStart {
		return 0, fmt.Errorf("scriptedFile: seek %d %d", offset, whence) //nolint:err113 // a test file
	}

	f.pos = 0

	return 0, nil
}

func (*scriptedFile) Close() error { return nil }

func (f *scriptedFile) Stat() (fs.FileInfo, error) { return regularInfo{size: f.size}, nil }

type regularInfo struct{ size int64 }

func (regularInfo) Name() string       { return "scripted" }
func (i regularInfo) Size() int64      { return i.size }
func (regularInfo) Mode() fs.FileMode  { return 0o600 }
func (regularInfo) ModTime() time.Time { return time.Time{} }
func (regularInfo) IsDir() bool        { return false }
func (regularInfo) Sys() any           { return nil }

func scriptedStore(t *testing.T, open func() (manifestreader.File, error)) *manifestreader.FileStore {
	t.Helper()

	store, err := manifestreader.NewFileStore(t.TempDir(), manifestreader.WithFileSystem(scriptedFS{open: open}))
	require.NoError(t, err)

	return store
}

func pathErr(errno syscall.Errno) error {
	return &fs.PathError{Op: "open", Path: "dir/object.json", Err: errno}
}

// TestFileStore_Get_Bounds: how much of a file a Get reads. A body is never read beyond one byte past the limit,
// whatever size the file said it had, in the read of an answer and in the hashing pass of a conditional read; a
// read error and the end of the context stop the read where it is.
func TestFileStore_Get_Bounds(t *testing.T) {
	t.Parallel()

	const match = "match"

	data := bytes.Repeat([]byte("abcdefghij"), 10)

	tests := []struct {
		wantErr    error
		name       string
		etag       string
		limit      int64
		size       int64
		failAt     int
		piece      int
		length     int
		wantServed int
		cancel     bool
		wantBytes  bool
	}{
		{name: "exactly at the limit", limit: 100, size: 100, piece: 7, wantBytes: true, wantServed: 100},
		{name: "no size hint", limit: 100, piece: 7, wantBytes: true, wantServed: 100},
		{
			name: "one over: one byte past the limit is read, no more", limit: 99, size: 99, piece: 7,
			wantErr: manifestreader.ErrTooLarge, wantServed: 100,
		},
		{
			name: "far over: reads stop at limit plus one", limit: 10, size: 10, piece: 7,
			wantErr: manifestreader.ErrTooLarge, wantServed: 11,
		},
		{
			name: "limit zero", piece: 7, wantErr: manifestreader.ErrTooLarge, wantServed: 1,
		},
		{name: "no limit", limit: math.MaxInt64, size: 100, piece: 7, wantBytes: true, wantServed: 100},
		{name: "a read error", limit: 100, size: 100, piece: 7, failAt: 28, wantErr: errDisk, wantServed: 28},
		{
			name: "the context ends between reads", limit: 1000, size: 1000, piece: 10, length: 1000, cancel: true,
			wantErr: context.Canceled, wantServed: 10,
		},
		{
			name: "hash: at the limit", etag: match, limit: 100, size: 100, piece: 13,
			wantErr: manifestreader.ErrNotModified, wantServed: 100,
		},
		{
			name: "hash: no limit", etag: match, limit: math.MaxInt64, size: 100, piece: 13,
			wantErr: manifestreader.ErrNotModified, wantServed: 100,
		},
		{
			name: "hash: over the limit stops one byte past it", etag: match, limit: 40, size: 40, piece: 13,
			wantErr: manifestreader.ErrTooLarge, wantServed: 41,
		},
		{
			name: "hash: a read error", etag: match, limit: 100, size: 100, piece: 13, failAt: 26,
			wantErr: errDisk, wantServed: 26,
		},
		{
			name: "hash: the context ends between reads", etag: match, limit: 1000, size: 1000, piece: 10,
			length: 1000, cancel: true, wantErr: context.Canceled, wantServed: 10,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			body := data

			if tt.length != 0 {
				body = bytes.Repeat([]byte("x"), tt.length)
			}

			file := &scriptedFile{data: body, piece: tt.piece, failAt: tt.failAt, size: tt.size}
			if tt.cancel {
				file.after = cancel
			}

			store := scriptedStore(t, func() (manifestreader.File, error) { return regularFile(file), nil })

			etag := tt.etag
			if etag == match {
				etag = etagOfBytes(body)
			}

			obj, err := store.Get(ctx, manifestreader.GetRequest{Key: hookKey, ETag: etag, Limit: tt.limit})

			assert.Equal(t, tt.wantServed, file.served, "bytes served by the file")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, manifestreader.Object{}, obj)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, data, obj.Bytes)
			assert.Equal(t, etagOfBytes(data), obj.ETag)
		})
	}
}

// TestFileStore_Get_OpenErrors: how an error of the file system is reported. A missing file (or a missing
// directory on its path) is not found; what a retry cannot fix without a change of the setup (permissions, a path
// that leaves the root, a name that is too long, a symbolic link loop, a file that is not regular) is denied;
// everything else is a retryable error. An error that comes after the context ended is classified as it is,
// unless it is the end of the context.
func TestFileStore_Get_OpenErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err           error
		wantIs        error
		name          string
		wantReason    string
		endCtx        bool
		wantRetryable bool
	}{
		{name: "does not exist", err: pathErr(syscall.ENOENT), wantIs: manifestreader.ErrNotFound},
		{name: "a parent is a file", err: pathErr(syscall.ENOTDIR), wantIs: manifestreader.ErrNotFound},
		{name: "permission", err: pathErr(syscall.EACCES), wantReason: manifestreader.ReasonDenied},
		{name: "operation not permitted", err: pathErr(syscall.EPERM), wantReason: manifestreader.ReasonDenied},
		{name: "symlink loop", err: pathErr(syscall.ELOOP), wantReason: manifestreader.ReasonDenied},
		{
			name: "a socket or a device without driver", err: pathErr(syscall.ENXIO),
			wantReason: manifestreader.ReasonDenied, wantIs: manifestreader.ErrNotRegular,
		},
		{
			name: "no such device", err: pathErr(syscall.ENODEV),
			wantReason: manifestreader.ReasonDenied, wantIs: manifestreader.ErrNotRegular,
		},
		{
			name: "name too long", err: pathErr(syscall.ENAMETOOLONG),
			wantReason: manifestreader.ReasonDenied, wantIs: manifestreader.ErrKeyRefused,
		},
		{name: "not a regular file", err: manifestreader.ErrNotRegular, wantReason: manifestreader.ReasonDenied},
		{
			name: "I/O error", err: pathErr(syscall.EIO),
			wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name: "too many open files", err: pathErr(syscall.EMFILE),
			wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name: "too many open files, system", err: pathErr(syscall.ENFILE),
			wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name: "stale handle", err: pathErr(syscall.ESTALE),
			wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name: "out of memory", err: pathErr(syscall.ENOMEM),
			wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{name: "anything else", err: errDisk, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{
			name:       "an I/O error on a file whose name is the escape message",
			err:        &fs.PathError{Op: "open", Path: "dir/" + escapeText + ".json", Err: syscall.EIO},
			wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name:       "the escape error of os.Root, as a path error",
			err:        &fs.PathError{Op: "openat", Path: "link", Err: errEscaped},
			wantReason: manifestreader.ReasonDenied, wantIs: manifestreader.ErrOutsideRoot,
		},
		{name: "too large passes through", err: manifestreader.ErrTooLarge, wantIs: manifestreader.ErrTooLarge},
		{
			name: "the context ended", endCtx: true, err: context.Canceled,
			wantReason: manifestreader.ReasonError, wantRetryable: true, wantIs: context.Canceled,
		},
		{
			name: "an error after the context ended is classified as it is", endCtx: true,
			err: pathErr(syscall.EACCES), wantReason: manifestreader.ReasonDenied,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			store := scriptedStore(t, func() (manifestreader.File, error) {
				if tt.endCtx {
					cancel()
				}

				return manifestreader.File{}, tt.err
			})

			_, got := store.Get(ctx, manifestreader.GetRequest{Key: hookKey, Limit: 10})

			if tt.wantReason == "" {
				assert.Equal(t, tt.wantIs, got)

				return
			}

			fetchErr, ok := errors.AsType[*manifestreader.FetchError](got)
			require.True(t, ok, "%T", got)
			assert.Equal(t, tt.wantReason, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
			assert.False(t, fetchErr.Throttled)

			if tt.wantIs != nil {
				assert.ErrorIs(t, got, tt.wantIs)
			}
		})
	}
}

// TestFileStore_Get_RootErrors: the root directory has its own table. A root that is missing, or that answers with
// an I/O error, may be there at the next poll (a volume mounted late): a retryable error, never "not found" (the
// object is not what is missing) and never denied. Only a permission error is final.
func TestFileStore_Get_RootErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantReason    string
		errno         syscall.Errno
		wantRetryable bool
	}{
		{errno: syscall.ENOENT, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{errno: syscall.ENOTDIR, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{errno: syscall.EMFILE, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{errno: syscall.ENFILE, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{errno: syscall.EIO, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{errno: syscall.ESTALE, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{errno: syscall.ENOMEM, wantReason: manifestreader.ReasonError, wantRetryable: true},
		{errno: syscall.EACCES, wantReason: manifestreader.ReasonDenied},
		{errno: syscall.EPERM, wantReason: manifestreader.ReasonDenied},
	}

	for _, tt := range tests {
		t.Run(tt.errno.Error(), func(t *testing.T) {
			t.Parallel()

			cause := fmt.Errorf("%w: %w", manifestreader.ErrRootUnavailable, pathErr(tt.errno))
			store := scriptedStore(t, func() (manifestreader.File, error) { return manifestreader.File{}, cause })

			_, got := store.Get(t.Context(), manifestreader.GetRequest{Key: hookKey, Limit: 10})

			fetchErr, ok := errors.AsType[*manifestreader.FetchError](got)
			require.True(t, ok, "%T: %v", got, got)
			assert.Equal(t, tt.wantReason, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
			assert.False(t, fetchErr.Throttled)
			require.NotErrorIs(t, got, manifestreader.ErrNotFound)
			require.ErrorIs(t, got, manifestreader.ErrRootUnavailable, "the root stays a cause")
			require.ErrorIs(t, got, tt.errno)
		})
	}
}

func TestValidFileKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		key  string
		want bool
	}{
		{key: "a", want: true},
		{key: "a/b/c.json", want: true},
		{key: "..data/manifest.yaml", want: true},
		{key: "a/..b/c", want: true},
		{key: "with space/é", want: true},
		{key: ""},
		{key: "."},
		{key: ".."},
		{key: "/a"},
		{key: "a/"},
		{key: "a//b"},
		{key: "a/./b"},
		{key: keyParentInside},
		{key: "../a"},
		{key: keyBackslash},
		{key: "a\x00b"},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%q", tt.key), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, manifestreader.ValidFileKey(tt.key))
		})
	}
}
