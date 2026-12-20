package filestore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/filestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

const (
	pathDirA    = "dir/a.txt"
	fileA       = "a.txt"
	fileFlagSet = "flagset.yaml"

	contentInside = "inside"
	helloBody     = "hello"
)

// newFileStoreAt returns the store of dir.
func newFileStoreAt(t *testing.T, dir string) *filestore.Store {
	t.Helper()

	store, err := filestore.New(dir)
	require.NoError(t, err)

	return store
}

func writeTree(t *testing.T, root string, files map[string]string) {
	t.Helper()

	for name, content := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
}

// symlinkOrSkip makes a symbolic link; a platform that does not allow it (Windows without the privilege) skips
// the test with the reason.
func symlinkOrSkip(t *testing.T, target, link string) {
	t.Helper()

	err := os.Symlink(target, link)
	if err != nil {
		t.Skipf("this platform does not allow symbolic links here: %v", err)
	}
}

// wantDenied asserts a refused read: reason denied, not retryable, with the given cause.
func wantDenied(t *testing.T, err, cause error) {
	t.Helper()

	var fetchErr *objectstore.FetchError

	require.ErrorAs(t, err, &fetchErr)
	assert.Equal(t, objectstore.ReasonDenied, fetchErr.Reason)
	assert.False(t, fetchErr.Retryable)
	assert.False(t, fetchErr.Throttled)
	assert.ErrorIs(t, err, cause)
}

func TestNewFileStore(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))

	tests := []struct {
		name    string
		root    string
		wantErr bool
	}{
		{name: "a directory", root: dir},
		{name: "empty", root: "", wantErr: true},
		{name: "missing", root: filepath.Join(dir, "missing"), wantErr: true},
		{name: "a file", root: file, wantErr: true},
		{name: "relative", root: "."},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := filestore.New(tt.root)
			if tt.wantErr {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				assert.Nil(t, store)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, store)
		})
	}
}

// TestFileStore_ContainmentAndSymlinks is also the pin of the text of the error that [os.Root] returns for a path
// that leaves the root: the store recognises an escape by that text, because the standard library exports no
// value for it. If a Go release words it differently the rows that expect ErrOutsideRoot fail here. In production
// a miss fails closed: [os.Root] still refuses the path, and the store reports a retryable error instead of a
// denied one.
func TestFileStore_ContainmentAndSymlinks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup   func(t *testing.T, base, root string)
		wantErr error
		name    string
		key     string
		want    string
		wantNF  bool
	}{
		{
			name: "a plain file", key: pathDirA, want: contentInside,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{pathDirA: contentInside})
			},
		},
		{
			name: "a file link to a file inside is followed", key: "link.txt", want: contentInside,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{pathDirA: contentInside})
				symlinkOrSkip(t, pathDirA, filepath.Join(root, "link.txt"))
			},
		},
		{
			name: "a link whose target climbs and stays inside is followed", key: "dir/up.txt", want: contentInside,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{"other/a.txt": contentInside})
				require.NoError(t, os.MkdirAll(filepath.Join(root, "dir"), 0o750))
				symlinkOrSkip(t, "../other/a.txt", filepath.Join(root, "dir", "up.txt"))
			},
		},
		{
			name: "a directory link inside is followed", key: "dirlink/a.txt", want: contentInside,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{"real/a.txt": contentInside})
				symlinkOrSkip(t, "real", filepath.Join(root, "dirlink"))
			},
		},
		{
			name: "a chain of links inside is followed", key: "one", want: contentInside,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{"end.txt": contentInside})
				symlinkOrSkip(t, "two", filepath.Join(root, "one"))
				symlinkOrSkip(t, "three", filepath.Join(root, "two"))
				symlinkOrSkip(t, "end.txt", filepath.Join(root, "three"))
			},
		},
		{
			name: "a link to a file outside is refused", key: "escape.txt", wantErr: filestore.ErrOutsideRoot,
			setup: func(t *testing.T, base, root string) {
				t.Helper()

				writeTree(t, base, map[string]string{"secret.txt": "SECRET"})
				symlinkOrSkip(t, "../secret.txt", filepath.Join(root, "escape.txt"))
			},
		},
		{
			name:    "a link to a directory outside is refused",
			key:     "outdir/secret.txt",
			wantErr: filestore.ErrOutsideRoot,
			setup: func(t *testing.T, base, root string) {
				t.Helper()

				writeTree(t, base, map[string]string{"outside/secret.txt": "SECRET"})
				symlinkOrSkip(t, "../outside", filepath.Join(root, "outdir"))
			},
		},
		{
			name:    "an absolute link is refused even to a file inside",
			key:     "abs.txt",
			wantErr: filestore.ErrOutsideRoot,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{fileA: contentInside})
				symlinkOrSkip(t, filepath.Join(root, fileA), filepath.Join(root, "abs.txt"))
			},
		},
		{
			name:    "a link that leaves and comes back is refused",
			key:     "again.txt",
			wantErr: filestore.ErrOutsideRoot,
			setup: func(t *testing.T, base, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{fileA: contentInside})
				symlinkOrSkip(t, "../"+filepath.Base(root)+"/a.txt", filepath.Join(root, "again.txt"))

				_ = base
			},
		},
		{
			name: "a dangling link is a missing file", key: "dangling", wantNF: true,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				symlinkOrSkip(t, "nowhere", filepath.Join(root, "dangling"))
			},
		},
		{
			name: "a link loop is refused", key: "loop-a", wantErr: syscall.ELOOP,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				symlinkOrSkip(t, "loop-b", filepath.Join(root, "loop-a"))
				symlinkOrSkip(t, "loop-a", filepath.Join(root, "loop-b"))
			},
		},
		{
			name: "a file used as a directory is a missing file", key: "a.txt/child", wantNF: true,
			setup: func(t *testing.T, _, root string) {
				t.Helper()

				writeTree(t, root, map[string]string{fileA: contentInside})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := t.TempDir()
			root := filepath.Join(base, "root")
			require.NoError(t, os.Mkdir(root, 0o750))
			tt.setup(t, base, root)

			obj, err := newFileStoreAt(t, root).Get(t.Context(), objectstore.GetRequest{Key: tt.key, Limit: 1 << 10})

			switch {
			case tt.wantNF:
				require.ErrorIs(t, err, objectstore.ErrNotFound)
				assert.Equal(t, objectstore.Object{}, obj)
			case tt.wantErr != nil:
				wantDenied(t, err, tt.wantErr)
				assert.Equal(t, objectstore.Object{}, obj)
				assert.NotContains(t, string(obj.Bytes), "SECRET")
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.want, string(obj.Bytes))
			}
		})
	}
}

func TestFileStore_VersionIDIsNotSupported(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeTree(t, dir, map[string]string{fileA: "x"})

	obj, err := newFileStoreAt(
		t,
		dir,
	).Get(t.Context(), objectstore.GetRequest{Key: fileA, VersionID: "v1", Limit: 10})
	require.ErrorIs(t, err, objectstore.ErrNotFound)
	assert.Equal(t, objectstore.Object{}, obj)
}

func TestFileStore_DirectoryIsRefused(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeTree(t, dir, map[string]string{"sub/a.txt": "x"})

	_, err := newFileStoreAt(t, dir).Get(t.Context(), objectstore.GetRequest{Key: "sub", Limit: 10})
	wantDenied(t, err, filestore.ErrNotRegular)
}

// TestFileStore_RootThatIsNotThereIsRetryableAndRecovers: a volume that is mounted late is not a configuration
// error. The root is missing: a retryable error (the reader backs off and tries again), not "not found" and not
// denied. When the root is back, the next Get works.
func TestFileStore_RootThatIsNotThereIsRetryableAndRecovers(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "root")
	require.NoError(t, os.Mkdir(dir, 0o750))

	store := newFileStoreAt(t, dir)
	require.NoError(t, os.Remove(dir))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: fileA, Limit: 10})
	assert.Equal(t, objectstore.Object{}, obj)

	var fetchErr *objectstore.FetchError

	require.ErrorAs(t, err, &fetchErr)
	assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
	assert.True(t, fetchErr.Retryable)
	assert.False(t, fetchErr.Throttled)
	require.ErrorIs(t, err, filestore.ErrRootUnavailable)
	require.NotErrorIs(t, err, objectstore.ErrNotFound)

	// the mount appears
	writeTree(t, dir, map[string]string{fileA: "now it is there"})

	assert.Equal(t, []byte("now it is there"), mustGetFile(t, store, fileA, "").Bytes)
}

func TestFileStore_RootThatIsReplacedIsFollowed(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	root := filepath.Join(base, "root")
	writeTree(t, root, map[string]string{fileA: "first"})

	store := newFileStoreAt(t, root)
	assert.Equal(t, []byte("first"), mustGetFile(t, store, fileA, "").Bytes)

	// the whole directory is swapped, as a remounted volume is
	require.NoError(t, os.Rename(root, filepath.Join(base, "old")))
	writeTree(t, root, map[string]string{fileA: "second"})

	assert.Equal(t, []byte("second"), mustGetFile(t, store, fileA, "").Bytes)
}

func mustGetFile(t *testing.T, store objectstore.ObjectStore, key, etag string) objectstore.Object {
	t.Helper()

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, ETag: etag, Limit: 1 << 20})
	require.NoError(t, err)

	return obj
}

func TestFileStore_ETagIsTheQuotedSha256(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeTree(t, dir, map[string]string{fileA: helloBody})

	sum := sha256.Sum256([]byte(helloBody))

	obj := mustGetFile(t, newFileStoreAt(t, dir), fileA, "")
	assert.Equal(t, `"`+hex.EncodeToString(sum[:])+`"`, obj.ETag)
}

// TestFileStore_SameSizeSameTimeRewriteIsSeen is the case a stat-based validator gets wrong: the content changes,
// the size, the modification time and the inode do not.
func TestFileStore_SameSizeSameTimeRewriteIsSeen(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, fileA)
	require.NoError(t, os.WriteFile(path, []byte("AAAA"), 0o600))

	before, err := os.Stat(path)
	require.NoError(t, err)

	store := newFileStoreAt(t, dir)
	first := mustGetFile(t, store, fileA, "")

	require.NoError(t, os.WriteFile(path, []byte("BBBB"), 0o600))
	require.NoError(t, os.Chtimes(path, before.ModTime(), before.ModTime()))

	after, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, before.Size(), after.Size())
	require.True(t, before.ModTime().Equal(after.ModTime()), "the modification time is the one of before")
	require.True(t, os.SameFile(before, after), "the same inode")

	second := mustGetFile(t, store, fileA, first.ETag)
	assert.Equal(t, []byte("BBBB"), second.Bytes)
	assert.NotEqual(t, first.ETag, second.ETag)
}

func TestFileStore_ConfigMapSwap(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	root := filepath.Join(base, "mount")

	// the layout kubelet writes: a timestamped directory, ..data pointing to it, and one link per key
	writeTree(
		t,
		root,
		map[string]string{"..2024_01_a/flagset.yaml": "generation one", "..2024_01_a/sub/obj.json": "{}"},
	)
	symlinkOrSkip(t, "..2024_01_a", filepath.Join(root, "..data"))
	symlinkOrSkip(t, "..data/flagset.yaml", filepath.Join(root, fileFlagSet))
	symlinkOrSkip(t, "..data/sub", filepath.Join(root, "sub"))

	store := newFileStoreAt(t, root)
	first := mustGetFile(t, store, fileFlagSet, "")
	assert.Equal(t, []byte("generation one"), first.Bytes)
	assert.Equal(t, []byte("{}"), mustGetFile(t, store, "sub/obj.json", "").Bytes, "a link to a directory")

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: fileFlagSet, ETag: first.ETag, Limit: 100})
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// the swap: a new directory, ..data_tmp pointing to it, renamed over ..data (atomic), the old directory removed
	writeTree(
		t,
		root,
		map[string]string{"..2024_01_b/flagset.yaml": "generation two", "..2024_01_b/sub/obj.json": "[]"},
	)
	symlinkOrSkip(t, "..2024_01_b", filepath.Join(root, "..data_tmp"))
	require.NoError(t, os.Rename(filepath.Join(root, "..data_tmp"), filepath.Join(root, "..data")))
	require.NoError(t, os.RemoveAll(filepath.Join(root, "..2024_01_a")))

	second := mustGetFile(t, store, fileFlagSet, first.ETag)
	assert.Equal(t, []byte("generation two"), second.Bytes)
	assert.NotEqual(t, first.ETag, second.ETag)
	assert.Equal(t, []byte("[]"), mustGetFile(t, store, "sub/obj.json", "").Bytes)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: fileFlagSet, ETag: second.ETag, Limit: 100})
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// the data directory itself is a plain key
	assert.Equal(t, []byte("generation two"), mustGetFile(t, store, "..data/flagset.yaml", "").Bytes)
}

func TestFileStore_NameTooLongIsARefusedKey(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "dir"), 0o750))

	_, err := newFileStoreAt(t, dir).Get(t.Context(), objectstore.GetRequest{
		Key: "dir/" + strings.Repeat("n", 5000), Limit: 10,
	})
	wantDenied(t, err, filestore.ErrKeyRefused)
}

// These tests step into a Get at exact points of its read, through a file system that wraps the real one: a
// context that ends during a read, a writer that changes the file between the two passes, a read that fails half
// way.

const (
	hookSparseSize = 8 << 20
	hookKey        = "dir/object.json"
	heldETag       = `"held"`
)

var errDisk = errors.New("disk on fire")

// faultFS wraps the file system of the operating system. A file it opens is read in passes: the first one starts
// at the first read, the next one after a Seek (a conditional Get hashes the file, then seeks back to read it).
type faultFS struct {
	// wrap wraps the file as one pass reads it, from 1; nil leaves it alone.
	wrap func(key string, pass int, src io.Reader) io.Reader
	// between runs when the file is rewound for the next pass, before the rewind.
	between func(key string)
	// stat replaces the stat of the open file.
	stat func(filestore.Stater) (fs.FileInfo, error)
}

func (f faultFS) OpenFile(root, key string) (filestore.File, error) {
	file, err := filestore.OSFileSystem{}.OpenFile(root, key)
	if err != nil {
		return filestore.File{}, fmt.Errorf("open file: %w", err)
	}

	wrapped := &faultFile{ReadSeekCloser: file.ReadSeekCloser, Stater: file.Stater, fsys: f, key: key, pass: 1}

	return filestore.File{ReadSeekCloser: wrapped, Stater: wrapped}, nil
}

func (f faultFS) wrapped(key string, pass int, src io.Reader) io.Reader {
	if f.wrap == nil {
		return src
	}

	return f.wrap(key, pass, src)
}

type faultFile struct {
	io.ReadSeekCloser
	filestore.Stater

	src  io.Reader
	fsys faultFS
	key  string
	pass int
}

// Read starts the pass at its first read: what is armed to happen as a pass starts happens after the open.
func (f *faultFile) Read(buf []byte) (int, error) {
	if f.src == nil {
		f.src = f.fsys.wrapped(f.key, f.pass, f.ReadSeekCloser)
	}

	got, err := f.src.Read(buf)
	if errors.Is(err, io.EOF) {
		return got, io.EOF
	}

	if err != nil {
		return got, fmt.Errorf("read: %w", err)
	}

	return got, nil
}

func (f *faultFile) Seek(offset int64, whence int) (int64, error) {
	if f.fsys.between != nil {
		f.fsys.between(f.key)
	}

	pos, err := f.ReadSeekCloser.Seek(offset, whence)
	f.pass++
	f.src = nil

	if err != nil {
		return pos, fmt.Errorf("seek: %w", err)
	}

	return pos, nil
}

func (f *faultFile) Stat() (fs.FileInfo, error) {
	if f.fsys.stat != nil {
		return f.fsys.stat(f.Stater)
	}

	got, err := f.Stater.Stat()
	if err != nil {
		return got, fmt.Errorf("stat: %w", err)
	}

	return got, nil
}

// countdownContext reports an error after a number of looks at it: the context ends "during the read", whatever
// the speed of the machine.
type countdownContext struct {
	context.Context //nolint:containedctx // it is a context itself (embedded, not kept): only Err differs, as the interface needs

	err  error
	left atomic.Int64
}

func newCountdown(parent context.Context, looks int64, err error) *countdownContext {
	ctx := &countdownContext{Context: parent, err: err}
	ctx.left.Store(looks)

	return ctx
}

func (c *countdownContext) Err() error {
	if c.left.Add(-1) < 0 {
		return c.err
	}

	return nil
}

// countedFS counts the bytes the files served, in every pass.
type countedFS struct {
	served atomic.Int64
}

func (c *countedFS) fsys() faultFS {
	return faultFS{wrap: func(_ string, _ int, src io.Reader) io.Reader {
		return countReader{src: src, total: &c.served}
	}}
}

type countReader struct {
	src   io.Reader
	total *atomic.Int64
}

func (r countReader) Read(p []byte) (int, error) {
	read, err := r.src.Read(p)
	r.total.Add(int64(read))

	if errors.Is(err, io.EOF) {
		return read, io.EOF
	}

	if err != nil {
		return read, fmt.Errorf("read: %w", err)
	}

	return read, nil
}

func sparseFile(t *testing.T, dir string, size int64) {
	t.Helper()

	file, err := os.Create(filepath.Join(dir, filepath.FromSlash(hookKey)))
	require.NoError(t, err)
	require.NoError(t, file.Truncate(size))
	require.NoError(t, file.Close())
}

// faultStore is a store over a fresh directory, with a "dir" subdirectory, that reads through fsys.
func faultStore(t *testing.T, fsys filestore.FileSystem) (*filestore.Store, string) {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "dir"), 0o750))

	store, err := filestore.New(dir, filestore.WithFileSystem(fsys))
	require.NoError(t, err)

	return store, dir
}

func etagOfBytes(data []byte) string {
	sum := sha256.Sum256(data)

	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// TestFileStore_ContextEndsDuringTheRead: the context of a read of a large file ends after a few looks. The read
// stops with the context error and has read only a few chunks of the file, in the hashing pass and in the read
// pass, for a cancellation and for a deadline.
func TestFileStore_ContextEndsDuringTheRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cause error
		name  string
		etag  string
		looks int64
	}{
		{name: "cancelled during the hashing pass", cause: context.Canceled, etag: heldETag, looks: 4},
		{name: "deadline during the hashing pass", cause: context.DeadlineExceeded, etag: heldETag, looks: 4},
		{name: "cancelled during the read pass", cause: context.Canceled, looks: 4},
		{name: "deadline during the read pass", cause: context.DeadlineExceeded, looks: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counter := &countedFS{}
			store, dir := faultStore(t, counter.fsys())
			sparseFile(t, dir, hookSparseSize)

			ctx := newCountdown(t.Context(), tt.looks, tt.cause)

			obj, err := store.Get(ctx, objectstore.GetRequest{Key: hookKey, ETag: tt.etag, Limit: hookSparseSize})
			require.ErrorIs(t, err, tt.cause)
			assert.Equal(t, objectstore.Object{}, obj)

			fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
			require.True(t, ok)
			assert.True(t, fetchErr.Retryable)
			assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
			assert.Less(t, counter.served.Load(), int64(hookSparseSize/8), "the read stopped with the context")
		})
	}
}

// TestFileStore_FileChangesBetweenThePasses: whatever a writer does between the hashing pass and the read pass,
// the answer pairs bytes with the ETag of exactly those bytes, or is a clean error.
func TestFileStore_FileChangesBetweenThePasses(t *testing.T) {
	t.Parallel()

	original := []byte("0123456789abcdef")

	tests := []struct {
		change    func(t *testing.T, path string)
		name      string
		wantBytes []byte
	}{
		{
			name: "the file is removed: the open file is still read", wantBytes: original,
			change: func(t *testing.T, path string) {
				t.Helper()
				require.NoError(t, os.Remove(path))
			},
		},
		{
			name: "the file is replaced by a rename: the old content is read", wantBytes: original,
			change: func(t *testing.T, path string) {
				t.Helper()
				require.NoError(t, os.WriteFile(path+".new", []byte("replacement"), 0o600))
				require.NoError(t, os.Rename(path+".new", path))
			},
		},
		{
			name: "the file is rewritten in place", wantBytes: []byte("ABCDEFGHIJKLMNOP"),
			change: func(t *testing.T, path string) {
				t.Helper()
				require.NoError(t, os.WriteFile(path, []byte("ABCDEFGHIJKLMNOP"), 0o600))
			},
		},
		{
			name: "the file is cut in the middle in place (a torn read)", wantBytes: original[:8],
			change: func(t *testing.T, path string) {
				t.Helper()
				require.NoError(t, os.Truncate(path, 8))
			},
		},
		{
			name: "the file is emptied in place", wantBytes: []byte{},
			change: func(t *testing.T, path string) {
				t.Helper()
				require.NoError(t, os.Truncate(path, 0))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var path string

			store, dir := faultStore(t, faultFS{between: func(string) { tt.change(t, path) }})
			path = filepath.Join(dir, filepath.FromSlash(hookKey))
			require.NoError(t, os.WriteFile(path, original, 0o600))

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: hookKey, ETag: heldETag, Limit: 1 << 10})
			require.NoError(t, err)
			assert.Equal(t, tt.wantBytes, bytes.Clone(obj.Bytes))
			assert.Equal(t, etagOfBytes(tt.wantBytes), obj.ETag, "the ETag is the one of the bytes returned")
		})
	}
}

func TestFileStore_FileChangesBackToTheHeldContentBetweenThePasses(t *testing.T) {
	t.Parallel()

	var path string

	store, dir := faultStore(t, faultFS{between: func(string) {
		require.NoError(t, os.WriteFile(path, []byte("held content"), 0o600))
	}})
	path = filepath.Join(dir, filepath.FromSlash(hookKey))
	require.NoError(t, os.WriteFile(path, []byte("other content"), 0o600))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{
		Key: hookKey, ETag: etagOfBytes([]byte("held content")), Limit: 100,
	})
	require.NoError(t, err, "a full answer, not a not-modified one: the hashing pass saw other bytes")
	assert.Equal(t, []byte("held content"), obj.Bytes)
	assert.Equal(t, etagOfBytes([]byte("held content")), obj.ETag)
}

func TestFileStore_ReadErrorsAndGrowth(t *testing.T) {
	t.Parallel()

	failing := func(failPass int) func(string, int, io.Reader) io.Reader {
		return func(_ string, pass int, src io.Reader) io.Reader {
			if pass != failPass {
				return src
			}

			return io.MultiReader(io.LimitReader(src, 3), errReader{})
		}
	}

	growing := func(_ string, pass int, src io.Reader) io.Reader {
		if pass != 1 {
			return src
		}

		return io.MultiReader(src, bytes.NewReader([]byte("grew after the open")))
	}

	tests := []struct {
		wrap          func(string, int, io.Reader) io.Reader
		wantIs        error
		name          string
		etag          string
		wantReason    string
		wantRetryable bool
	}{
		{
			name: "a read error during the hashing pass", wrap: failing(1), etag: heldETag,
			wantIs: errDisk, wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "a read error during the read pass", wrap: failing(1),
			wantIs: errDisk, wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "a read error during the read pass after a hashing pass", wrap: failing(2), etag: heldETag,
			wantIs: errDisk, wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "a file that grew past the limit after it was opened", wrap: growing, etag: heldETag,
			wantIs: objectstore.ErrTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, dir := faultStore(t, faultFS{wrap: tt.wrap})
			require.NoError(
				t,
				os.WriteFile(filepath.Join(dir, filepath.FromSlash(hookKey)), []byte("0123456789"), 0o600),
			)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: hookKey, ETag: tt.etag, Limit: 10})
			require.ErrorIs(t, err, tt.wantIs)
			assert.Equal(t, objectstore.Object{}, obj)

			if tt.wantReason != "" {
				fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok)
				assert.Equal(t, tt.wantReason, fetchErr.Reason)
				assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
			}
		})
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errDisk }

func TestFileStore_StatOfTheOpenFileFails(t *testing.T) {
	t.Parallel()

	store, dir := faultStore(t, faultFS{stat: func(filestore.Stater) (fs.FileInfo, error) {
		return nil, &fs.PathError{Op: "fstat", Path: hookKey, Err: syscall.EIO}
	}})
	require.NoError(t, os.WriteFile(filepath.Join(dir, filepath.FromSlash(hookKey)), []byte("x"), 0o600))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: hookKey, Limit: 10})
	assert.Equal(t, objectstore.Object{}, obj)

	fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
	assert.True(t, fetchErr.Retryable)
}

// TestFileStore_ConcurrentNonAtomicWriter: a writer rewrites the file in place, over and over, while readers read
// it. Every answer pairs bytes with the ETag of exactly those bytes, whatever mixture of old and new bytes the
// reader saw (a torn read has a hash of its own).
func TestFileStore_ConcurrentNonAtomicWriter(t *testing.T) {
	t.Parallel()

	store, dir := faultStore(t, filestore.OSFileSystem{})
	path := filepath.Join(dir, filepath.FromSlash(hookKey))
	contents := [][]byte{bytes.Repeat([]byte("a"), 100_000), bytes.Repeat([]byte("b"), 90_000), []byte("short")}
	require.NoError(t, os.WriteFile(path, contents[0], 0o600))

	const writes, readers, reads = 60, 4, 30

	writeErr := make(chan error, 1)

	go func() {
		for i := range writes {
			err := os.WriteFile(path, contents[i%len(contents)], 0o600)
			if err != nil {
				writeErr <- err

				return
			}
		}

		writeErr <- nil
	}()

	type answer struct {
		err error
		obj objectstore.Object
	}

	answers := make(chan answer, readers*reads)

	for range readers {
		go func() {
			for range reads {
				obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: hookKey, Limit: 1 << 20})
				answers <- answer{obj: obj, err: err}
			}
		}()
	}

	for range readers * reads {
		got := <-answers
		require.NoError(t, got.err)
		assert.Equal(t, etagOfBytes(got.obj.Bytes), got.obj.ETag, "the ETag of the bytes returned, whatever they are")
	}

	require.NoError(t, <-writeErr)
}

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
	open func() (filestore.File, error)
}

func (s scriptedFS) OpenFile(string, string) (filestore.File, error) { return s.open() }

// regularFile is the File of a scripted file: a regular file of the size it says.
func regularFile(file *scriptedFile) filestore.File {
	return filestore.File{ReadSeekCloser: file, Stater: file}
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

// errScriptedSeek is what a scriptedFile answers to a seek other than back to the start.
var errScriptedSeek = errors.New("scriptedFile: unsupported seek")

func (f *scriptedFile) Seek(offset int64, whence int) (int64, error) {
	if offset != 0 || whence != io.SeekStart {
		return 0, fmt.Errorf("%w: seek %d %d", errScriptedSeek, offset, whence)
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

func scriptedStore(t *testing.T, open func() (filestore.File, error)) *filestore.Store {
	t.Helper()

	store, err := filestore.New(t.TempDir(), filestore.WithFileSystem(scriptedFS{open: open}))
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
			wantErr: objectstore.ErrTooLarge, wantServed: 100,
		},
		{
			name: "far over: reads stop at limit plus one", limit: 10, size: 10, piece: 7,
			wantErr: objectstore.ErrTooLarge, wantServed: 11,
		},
		{
			name: "limit zero", piece: 7, wantErr: objectstore.ErrTooLarge, wantServed: 1,
		},
		{name: "no limit", limit: math.MaxInt64, size: 100, piece: 7, wantBytes: true, wantServed: 100},
		{name: "a read error", limit: 100, size: 100, piece: 7, failAt: 28, wantErr: errDisk, wantServed: 28},
		{
			name: "the context ends between reads", limit: 1000, size: 1000, piece: 10, length: 1000, cancel: true,
			wantErr: context.Canceled, wantServed: 10,
		},
		{
			name: "hash: at the limit", etag: match, limit: 100, size: 100, piece: 13,
			wantErr: objectstore.ErrNotModified, wantServed: 100,
		},
		{
			name: "hash: no limit", etag: match, limit: math.MaxInt64, size: 100, piece: 13,
			wantErr: objectstore.ErrNotModified, wantServed: 100,
		},
		{
			name: "hash: over the limit stops one byte past it", etag: match, limit: 40, size: 40, piece: 13,
			wantErr: objectstore.ErrTooLarge, wantServed: 41,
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

			store := scriptedStore(t, func() (filestore.File, error) { return regularFile(file), nil })

			etag := tt.etag
			if etag == match {
				etag = etagOfBytes(body)
			}

			obj, err := store.Get(ctx, objectstore.GetRequest{Key: hookKey, ETag: etag, Limit: tt.limit})

			assert.Equal(t, tt.wantServed, file.served, "bytes served by the file")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, objectstore.Object{}, obj)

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
		{name: "does not exist", err: pathErr(syscall.ENOENT), wantIs: objectstore.ErrNotFound},
		{name: "a parent is a file", err: pathErr(syscall.ENOTDIR), wantIs: objectstore.ErrNotFound},
		{name: "permission", err: pathErr(syscall.EACCES), wantReason: objectstore.ReasonDenied},
		{name: "operation not permitted", err: pathErr(syscall.EPERM), wantReason: objectstore.ReasonDenied},
		{name: "symlink loop", err: pathErr(syscall.ELOOP), wantReason: objectstore.ReasonDenied},
		{
			name: "a socket or a device without driver", err: pathErr(syscall.ENXIO),
			wantReason: objectstore.ReasonDenied, wantIs: filestore.ErrNotRegular,
		},
		{
			name: "no such device", err: pathErr(syscall.ENODEV),
			wantReason: objectstore.ReasonDenied, wantIs: filestore.ErrNotRegular,
		},
		{
			name: "name too long", err: pathErr(syscall.ENAMETOOLONG),
			wantReason: objectstore.ReasonDenied, wantIs: filestore.ErrKeyRefused,
		},
		{name: "not a regular file", err: filestore.ErrNotRegular, wantReason: objectstore.ReasonDenied},
		{
			name: "I/O error", err: pathErr(syscall.EIO),
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "too many open files", err: pathErr(syscall.EMFILE),
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "too many open files, system", err: pathErr(syscall.ENFILE),
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "stale handle", err: pathErr(syscall.ESTALE),
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "out of memory", err: pathErr(syscall.ENOMEM),
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{name: "anything else", err: errDisk, wantReason: objectstore.ReasonError, wantRetryable: true},
		{
			name:       "an I/O error on a file whose name is the escape message",
			err:        &fs.PathError{Op: "open", Path: "dir/" + escapeText + ".json", Err: syscall.EIO},
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name:       "the escape error of os.Root, as a path error",
			err:        &fs.PathError{Op: "openat", Path: "link", Err: errEscaped},
			wantReason: objectstore.ReasonDenied, wantIs: filestore.ErrOutsideRoot,
		},
		{name: "too large passes through", err: objectstore.ErrTooLarge, wantIs: objectstore.ErrTooLarge},
		{
			name: "the context ended", endCtx: true, err: context.Canceled,
			wantReason: objectstore.ReasonError, wantRetryable: true, wantIs: context.Canceled,
		},
		{
			name: "an error after the context ended is classified as it is", endCtx: true,
			err: pathErr(syscall.EACCES), wantReason: objectstore.ReasonDenied,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			store := scriptedStore(t, func() (filestore.File, error) {
				if tt.endCtx {
					cancel()
				}

				return filestore.File{}, tt.err
			})

			_, got := store.Get(ctx, objectstore.GetRequest{Key: hookKey, Limit: 10})

			if tt.wantReason == "" {
				assert.Equal(t, tt.wantIs, got)

				return
			}

			fetchErr, ok := errors.AsType[*objectstore.FetchError](got)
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
		{errno: syscall.ENOENT, wantReason: objectstore.ReasonError, wantRetryable: true},
		{errno: syscall.ENOTDIR, wantReason: objectstore.ReasonError, wantRetryable: true},
		{errno: syscall.EMFILE, wantReason: objectstore.ReasonError, wantRetryable: true},
		{errno: syscall.ENFILE, wantReason: objectstore.ReasonError, wantRetryable: true},
		{errno: syscall.EIO, wantReason: objectstore.ReasonError, wantRetryable: true},
		{errno: syscall.ESTALE, wantReason: objectstore.ReasonError, wantRetryable: true},
		{errno: syscall.ENOMEM, wantReason: objectstore.ReasonError, wantRetryable: true},
		{errno: syscall.EACCES, wantReason: objectstore.ReasonDenied},
		{errno: syscall.EPERM, wantReason: objectstore.ReasonDenied},
	}

	for _, tt := range tests {
		t.Run(tt.errno.Error(), func(t *testing.T) {
			t.Parallel()

			cause := fmt.Errorf("%w: %w", filestore.ErrRootUnavailable, pathErr(tt.errno))
			store := scriptedStore(t, func() (filestore.File, error) { return filestore.File{}, cause })

			_, got := store.Get(t.Context(), objectstore.GetRequest{Key: hookKey, Limit: 10})

			fetchErr, ok := errors.AsType[*objectstore.FetchError](got)
			require.True(t, ok, "%T: %v", got, got)
			assert.Equal(t, tt.wantReason, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
			assert.False(t, fetchErr.Throttled)
			require.NotErrorIs(t, got, objectstore.ErrNotFound)
			require.ErrorIs(t, got, filestore.ErrRootUnavailable, "the root stays a cause")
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
		{key: "..data/flagset.yaml", want: true},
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

			assert.Equal(t, tt.want, storekit.ValidKey(tt.key))
		})
	}
}
