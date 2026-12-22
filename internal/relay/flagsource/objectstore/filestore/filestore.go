package filestore

import (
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
	"slices"
	"syscall"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

const (
	// fileChunk is the size of one read: the context is looked at between two reads, and it is the buffer of the
	// hashing pass, which therefore allocates nothing that grows with the file.
	fileChunk = 32 << 10
	// maxPrealloc bounds the buffer reserved from the size the file had when it was opened.
	maxPrealloc = 64 << 20
	// escapeMessage is the text of the error [os.Root] returns for a path that leaves the root. The standard
	// library has no exported value for it; a test pins this text so a change of it is noticed.
	escapeMessage = "path escapes from parent"
)

// FileOpenFlags are the flags with which a store opens a key to read it: read-only, and on Unix without blocking, so
// that a FIFO that took the place of a file is refused (after the type is read from the open handle) instead of
// waiting for a writer. The publisher opens keys with the same flags as the reader.
const FileOpenFlags = openFlags

// Causes carried by the [*objectstore.FetchError] of a [Store]. They are for [errors.Is]; the reader reports only the
// reason.
var (
	// ErrKeyRefused is the cause of a key that is not a clean relative slash path: empty, absolute, with a ".",
	// ".." or empty element, a trailing slash, a backslash or a NUL byte.
	ErrKeyRefused = errors.New("objectstore: file key refused")
	// ErrOutsideRoot is the cause of a path that leaves the root directory through a symbolic link.
	ErrOutsideRoot = errors.New("objectstore: path leaves the root directory")
	// ErrNotRegular is the cause of a key that names a directory, a device, a socket or a FIFO.
	ErrNotRegular = errors.New("objectstore: not a regular file")
	// ErrRootUnavailable is the cause of a root directory that cannot be opened.
	ErrRootUnavailable = errors.New("objectstore: root directory unavailable")
)

var _ objectstore.ObjectStore = (*Store)(nil)

// Store is an [objectstore.ObjectStore] over a directory of the local file system (a development directory, a volume
// mount, a Kubernetes ConfigMap or Secret mount).
//
// Keys are relative slash paths under the root. A key that is empty, absolute, or has a ".", ".." or empty
// element is refused ([ErrKeyRefused], reason denied). Every path is resolved with [os.Root], so it cannot leave
// the root: a symbolic link inside the root that points to somewhere inside the root is followed (a ConfigMap
// mount is a tree of such links), one that points outside, and any absolute link, is refused
// ([ErrOutsideRoot], reason denied). Only regular files are served; a directory, device, socket or FIFO is
// refused without being read ([ErrNotRegular]), and opening never blocks.
//
// The ETag is the quoted sha256 of the bytes. A conditional Get reads the file to decide: an unchanged file is answered
// with [objectstore.ErrNotModified] after one streaming pass that allocates a fixed buffer and returns no body, a
// changed one costs a second pass. The answer never relies on the size or the modification time of the file, so a
// rewrite that keeps both is still seen. See docs/userguide/reference/directory-flag-source.md.
//
// VersionID is not supported: a file has no versions, so a request for one is answered with [objectstore.ErrNotFound].
// The store holds no state and is safe for concurrent use; the root is opened on each call, so a root that is replaced
// (a swapped mount) is followed.
type Store struct {
	objectstore.NoLifecycle

	fsys FileSystem
	root string
}

// File is an open file of a [FileSystem]: its content, and what it is.
type File struct {
	io.ReadSeekCloser
	// Stater describes the open file. The type is read from the handle, never from an earlier lookup, so a path
	// swapped in between cannot make the store read a file it did not look at: the store serves a file that is
	// regular and refuses any other.
	Stater
}

// Stater describes an open file; an [*os.File] is one.
type Stater interface {
	Stat() (fs.FileInfo, error)
}

// FileSystem opens the files of a [Store]. [OSFileSystem] is the one the store uses unless
// [WithFileSystem] sets another: a wrapper around it can inject a fault, or a writer, at an exact point of a
// read.
type FileSystem interface {
	// OpenFile opens the valid key (see [storekit.ValidKey]) under the directory root for reading, and describes the
	// open file. An error of the root directory has [ErrRootUnavailable] among its causes.
	OpenFile(root, key string) (File, error)
}

// OSFileSystem is the [FileSystem] of the operating system: the root is opened with [OpenFileRoot] and the key
// with [FileOpenFlags], so the key cannot leave the root and a FIFO does not block.
type OSFileSystem struct{}

// Option configures [New].
type Option func(*Store)

// OpenFile implements [FileSystem].
func (OSFileSystem) OpenFile(root, key string) (File, error) {
	dir, err := OpenFileRoot(root)
	if err != nil {
		return File{}, err
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = dir.Close() }()

	file, err := dir.OpenFile(FileKeyPath(key), openFlags, 0)
	if err != nil {
		return File{}, fmt.Errorf("open: %w", err)
	}

	return File{ReadSeekCloser: file, Stater: file}, nil
}

// WithFileSystem sets the file system of the store (default [OSFileSystem]).
func WithFileSystem(fsys FileSystem) Option {
	return func(s *Store) { s.fsys = fsys }
}

// New returns the store of the directory root. It checks that root is a directory now; a root that
// disappears later (an unmounted volume) makes Get fail with a retryable [*objectstore.FetchError] whose causes include
// [ErrRootUnavailable], so the reader backs off and recovers when the root is back.
func New(root string, opts ...Option) (*Store, error) {
	if root == "" {
		return nil, fmt.Errorf("%w: the root directory is empty", objectstore.ErrInvalidConfig)
	}

	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("%w: root directory: %w", objectstore.ErrInvalidConfig, err)
	}

	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("%w: root directory: %w", objectstore.ErrInvalidConfig, err)
	}

	if !info.IsDir() {
		return nil, fmt.Errorf("%w: root directory %q is not a directory", objectstore.ErrInvalidConfig, root)
	}

	store := &Store{root: abs, fsys: OSFileSystem{}}

	for _, opt := range opts {
		opt(store)
	}

	return store, nil
}

// Get implements [objectstore.ObjectStore]. See [Store] for the rules.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	err := ctx.Err()
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("read file: %w", storekit.Interrupted(err))
	}

	if !storekit.ValidKey(req.Key) {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrKeyRefused, Reason: objectstore.ReasonDenied}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound
	}

	limit := max(req.Limit, 0)

	file, info, err := s.open(ctx, req.Key)
	if err != nil {
		return objectstore.Object{}, err
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = file.Close() }()

	size := info.Size()

	if size > limit {
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	if req.ETag != "" {
		sum, hashErr := hashFile(ctx, file.ReadSeekCloser, limit)
		if hashErr != nil {
			return objectstore.Object{}, fileFailure(ctx, hashErr)
		}

		if etagOfSum(sum) == req.ETag {
			return objectstore.Object{}, objectstore.ErrNotModified
		}

		_, err = file.Seek(0, io.SeekStart)
		if err != nil {
			return objectstore.Object{}, fileFailure(ctx, err)
		}
	}

	data, err := readBounded(ctx, file.ReadSeekCloser, size, limit)
	if err != nil {
		return objectstore.Object{}, fileFailure(ctx, err)
	}

	return objectstore.Object{
		Bytes: data, ETag: etagOfSum(sha256.Sum256(data)), Marker: markerOf(info), Modified: info.ModTime().UTC(),
	}, nil
}

// open opens the key under the root without blocking, and returns the file with what it was (its size and its time).
// A failure is
// already classified (see [fileFailure]).
func (s *Store) open(ctx context.Context, key string) (File, os.FileInfo, error) {
	file, err := s.fsys.OpenFile(s.root, key)
	if err != nil {
		return File{}, nil, fileFailure(ctx, err)
	}

	// the type is read from the open file, not from an earlier lookup: a path swapped between the two cannot
	// make the store read a file it did not look at
	info, err := file.Stat()
	if err != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = file.Close()

		return File{}, nil, fileFailure(ctx, fmt.Errorf("stat: %w", err))
	}

	if !info.Mode().IsRegular() {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = file.Close()

		return File{}, nil, fileFailure(ctx, fmt.Errorf("%w: %s", ErrNotRegular, info.Mode().Type()))
	}

	return file, info, nil
}

// OpenFileRoot opens the root directory of a file store the way the reader does: the lookup requires a directory,
// so a FIFO in its place is refused before it is opened. The error is [ErrRootUnavailable]. The publisher of a
// file store opens its root with this function, so reader and writer resolve a key in the same way.
func OpenFileRoot(dir string) (*os.Root, error) {
	// "/." makes the lookup itself require a directory (ENOTDIR otherwise): a FIFO that took the place of the root
	// is refused before it is opened, where os.OpenRoot would open it, and wait for a writer.
	root, err := os.OpenRoot(dir + string(filepath.Separator) + ".")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRootUnavailable, err)
	}

	return root, nil
}

// FileKeyPath maps a valid key (see [storekit.ValidKey]) to the path below the root of the store. It is the only
// key-to-path mapping of reader and publisher.
func FileKeyPath(key string) string { return filepath.FromSlash(key) }

func etagOfSum(sum [sha256.Size]byte) string {
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

// hashFile hashes the file in fixed chunks, reading at most limit+1 bytes.
func hashFile(ctx context.Context, file io.Reader, limit int64) ([sha256.Size]byte, error) {
	var sum [sha256.Size]byte

	hasher := sha256.New()
	chunk := make([]byte, fileChunk)

	var total int64

	for {
		ctxErr := ctx.Err()
		if ctxErr != nil {
			return sum, fmt.Errorf("hash file: %w", ctxErr)
		}

		want := int64(len(chunk))
		if limit < math.MaxInt64 {
			want = min(want, limit+1-total)
		}

		count, err := file.Read(chunk[:want])
		total += int64(count)
		_, _ = hasher.Write(chunk[:count]) // a hash.Hash never fails

		if total > limit {
			return sum, objectstore.ErrTooLarge
		}

		if errors.Is(err, io.EOF) {
			hasher.Sum(sum[:0])

			return sum, nil
		}

		if err != nil {
			return sum, fmt.Errorf("hash file: %w", err)
		}
	}
}

// readBounded reads the whole of r into one buffer: of the size the file had, and never more than limit+1 bytes are
// requested from r. A body longer than limit is [objectstore.ErrTooLarge]. ctx is looked at between the reads.
func readBounded(ctx context.Context, src io.Reader, size, limit int64) ([]byte, error) {
	buf := make([]byte, 0, min(size+1, maxPrealloc))

	for {
		ctxErr := ctx.Err()
		if ctxErr != nil {
			return nil, fmt.Errorf("read file: %w", ctxErr)
		}

		if len(buf) == cap(buf) {
			buf = slices.Grow(buf, fileChunk)
		}

		room := buf[len(buf):cap(buf)]
		if len(room) > fileChunk {
			room = room[:fileChunk]
		}

		if limit < math.MaxInt64 {
			room = room[:min(int64(len(room)), limit+1-int64(len(buf)))]
		}

		count, err := src.Read(room)
		buf = buf[:len(buf)+count]

		if int64(len(buf)) > limit {
			return nil, objectstore.ErrTooLarge
		}

		if errors.Is(err, io.EOF) {
			return buf, nil
		}

		if err != nil {
			return nil, fmt.Errorf("read file: %w", err)
		}
	}
}

// fileFailure maps the error of a file operation to the results of [objectstore.ObjectStore].
func fileFailure(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, objectstore.ErrTooLarge):
		return err
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return fmt.Errorf("file store: %w", storekit.Interrupted(err))
	}

	return classifyFileError(err)
}

// classifyFileError maps an error of the operating system. A missing file (or a missing directory on its path) is
// [objectstore.ErrNotFound]; what a retry cannot fix without a change of the setup (permissions, a path that leaves the
// root, a name that is too long, a symbolic link loop, a file that is not regular) is denied; everything else (I/O
// errors, exhausted descriptors, a stale handle) is a retryable error. An error of the root directory goes through
// [classifyRoot]: it is never "not found", because the object is not what is missing.
func classifyFileError(err error) error {
	if errors.Is(err, ErrRootUnavailable) {
		return classifyRoot(err)
	}

	switch {
	case errors.Is(err, ErrNotRegular):
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return objectstore.ErrNotFound
	case errors.Is(err, syscall.ENAMETOOLONG):
		return &objectstore.FetchError{Err: fmt.Errorf("%w: %w", ErrKeyRefused, err), Reason: objectstore.ReasonDenied}
	case errors.Is(err, syscall.ENODEV), isIrregularOpen(err):
		return &objectstore.FetchError{Err: fmt.Errorf("%w: %w", ErrNotRegular, err), Reason: objectstore.ReasonDenied}
	case errors.Is(err, fs.ErrPermission), errors.Is(err, syscall.ELOOP):
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	case isEscape(err):
		// fail closed: if a Go release words the message differently the escape is still refused (os.Root
		// refuses it), only as a retryable error instead of a denied one. TestFileStore_ContainmentAndSymlinks
		// pins the text against the real os.Root.
		return &objectstore.FetchError{Err: fmt.Errorf("%w: %w", ErrOutsideRoot, err), Reason: objectstore.ReasonDenied}
	}

	return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
}

// isEscape reports the error [os.Root] returns for a path that leaves the root. It compares the text of each error
// of the chain exactly, and not the text of the whole error: that one names the path, and a file called
// "path escapes from parent.json" must not be taken for an escape.
func isEscape(err error) bool {
	for current := err; current != nil; current = errors.Unwrap(current) {
		//idioms:allow errtext: os.Root returns an untyped error; exact leaf match avoids matching filenames
		if current.Error() == escapeMessage {
			return true
		}
	}

	return false
}

// classifyRoot maps the error of opening the root directory. Only a permission error is final: a root that does
// not exist yet (a volume mounted late), is out of descriptors, or answers with an I/O error may be there at the
// next poll, so the reader backs off and retries as for any transient failure.
func classifyRoot(err error) error {
	if errors.Is(err, fs.ErrPermission) {
		return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	}

	return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
}
