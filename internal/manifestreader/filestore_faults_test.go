package manifestreader_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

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
	stat func(manifestreader.Stater) (fs.FileInfo, error)
}

func (f faultFS) OpenFile(root, key string) (manifestreader.File, error) {
	file, err := manifestreader.OSFileSystem{}.OpenFile(root, key)
	if err != nil {
		return manifestreader.File{}, err
	}

	wrapped := &faultFile{ReadSeekCloser: file.ReadSeekCloser, Stater: file.Stater, fsys: f, key: key, pass: 1}

	return manifestreader.File{ReadSeekCloser: wrapped, Stater: wrapped}, nil
}

func (f faultFS) wrapped(key string, pass int, src io.Reader) io.Reader {
	if f.wrap == nil {
		return src
	}

	return f.wrap(key, pass, src)
}

type faultFile struct {
	io.ReadSeekCloser
	manifestreader.Stater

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

	return f.src.Read(buf)
}

func (f *faultFile) Seek(offset int64, whence int) (int64, error) {
	if f.fsys.between != nil {
		f.fsys.between(f.key)
	}

	pos, err := f.ReadSeekCloser.Seek(offset, whence)
	f.pass++
	f.src = nil

	return pos, err
}

func (f *faultFile) Stat() (fs.FileInfo, error) {
	if f.fsys.stat != nil {
		return f.fsys.stat(f.Stater)
	}

	return f.Stater.Stat()
}

// countdownContext reports an error after a number of looks at it: the context ends "during the read", whatever
// the speed of the machine.
type countdownContext struct {
	context.Context //nolint:containedctx // it wraps a context to change its Err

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
	n, err := r.src.Read(p)
	r.total.Add(int64(n))

	return n, err
}

func sparseFile(t *testing.T, dir string, size int64) {
	t.Helper()

	file, err := os.Create(filepath.Join(dir, filepath.FromSlash(hookKey)))
	require.NoError(t, err)
	require.NoError(t, file.Truncate(size))
	require.NoError(t, file.Close())
}

// faultStore is a store over a fresh directory, with a "dir" subdirectory, that reads through fsys.
func faultStore(t *testing.T, fsys manifestreader.FileSystem) (*manifestreader.FileStore, string) {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "dir"), 0o750))

	store, err := manifestreader.NewFileStore(dir, manifestreader.WithFileSystem(fsys))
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

			obj, err := store.Get(ctx, manifestreader.GetRequest{Key: hookKey, ETag: tt.etag, Limit: hookSparseSize})
			require.ErrorIs(t, err, tt.cause)
			assert.Equal(t, manifestreader.Object{}, obj)

			fetchErr, ok := errors.AsType[*manifestreader.FetchError](err)
			require.True(t, ok)
			assert.True(t, fetchErr.Retryable)
			assert.Equal(t, manifestreader.ReasonError, fetchErr.Reason)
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

			obj, err := store.Get(t.Context(), manifestreader.GetRequest{Key: hookKey, ETag: heldETag, Limit: 1 << 10})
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

	obj, err := store.Get(t.Context(), manifestreader.GetRequest{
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
			wantIs: errDisk, wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name: "a read error during the read pass", wrap: failing(1),
			wantIs: errDisk, wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name: "a read error during the read pass after a hashing pass", wrap: failing(2), etag: heldETag,
			wantIs: errDisk, wantReason: manifestreader.ReasonError, wantRetryable: true,
		},
		{
			name: "a file that grew past the limit after it was opened", wrap: growing, etag: heldETag,
			wantIs: manifestreader.ErrTooLarge,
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

			obj, err := store.Get(t.Context(), manifestreader.GetRequest{Key: hookKey, ETag: tt.etag, Limit: 10})
			require.ErrorIs(t, err, tt.wantIs)
			assert.Equal(t, manifestreader.Object{}, obj)

			if tt.wantReason != "" {
				fetchErr, ok := errors.AsType[*manifestreader.FetchError](err)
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

	store, dir := faultStore(t, faultFS{stat: func(manifestreader.Stater) (fs.FileInfo, error) {
		return nil, &fs.PathError{Op: "fstat", Path: hookKey, Err: syscall.EIO}
	}})
	require.NoError(t, os.WriteFile(filepath.Join(dir, filepath.FromSlash(hookKey)), []byte("x"), 0o600))

	obj, err := store.Get(t.Context(), manifestreader.GetRequest{Key: hookKey, Limit: 10})
	assert.Equal(t, manifestreader.Object{}, obj)

	fetchErr, ok := errors.AsType[*manifestreader.FetchError](err)
	require.True(t, ok)
	assert.Equal(t, manifestreader.ReasonError, fetchErr.Reason)
	assert.True(t, fetchErr.Retryable)
}

// TestFileStore_ConcurrentNonAtomicWriter: a writer rewrites the file in place, over and over, while readers read
// it. Every answer pairs bytes with the ETag of exactly those bytes, whatever mixture of old and new bytes the
// reader saw (a torn read has a hash of its own).
func TestFileStore_ConcurrentNonAtomicWriter(t *testing.T) {
	t.Parallel()

	store, dir := faultStore(t, manifestreader.OSFileSystem{})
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
		obj manifestreader.Object
	}

	answers := make(chan answer, readers*reads)

	for range readers {
		go func() {
			for range reads {
				obj, err := store.Get(t.Context(), manifestreader.GetRequest{Key: hookKey, Limit: 1 << 20})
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
