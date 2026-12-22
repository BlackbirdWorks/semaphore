package statedir

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"slices"
	"sync"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// Names of the files of the layout (version 1).
const (
	versionFile  = "VERSION"
	lockFile     = "LOCK"
	snapshotFile = "snapshot.json"
	// legacyStateFile is the name the state file had in earlier versions. It is read when snapshotFile is missing, and
	// removed after the first save.
	legacyStateFile = "manifest.json"
	objectsDir      = "objects"
	tmpPrefix       = ".tmp-"
	layoutVersion   = 1
	// versionContent is the content of the VERSION file. A directory with another VERSION is not ours.
	versionContent = "semaphore-snapshot-state 1\n"
	// legacyVersionContent is the VERSION of earlier versions: still ours, and left as it is.
	legacyVersionContent = "semaphore-manifest-state 1\n"
	// versionLimit bounds the read of the VERSION file.
	versionLimit = 64
	// envelopeSlack and envelopeEntry bound the state file beyond the base64 of the snapshot: the JSON frame, and
	// per object (or per stale name) its checksum, size and names.
	envelopeSlack = 64 << 10
	envelopeEntry = 1 << 10
)

// Closed reasons of a failed save, in [cachestate.StateStatus.LastSaveError] and the metrics.
const (
	// ReasonNoSpace is a full disk or an exhausted quota.
	ReasonNoSpace = "no-space"
	// ReasonDenied is a permission failure or a read-only file system.
	ReasonDenied = "denied"
	// ReasonIO is any other failure of the file system (EIO, a failed fsync or rename).
	ReasonIO = "io"
	// ReasonUnsafe is a directory that is not ours any more (a foreign layout version or foreign files).
	ReasonUnsafe = "unsafe"
)

// Closed reasons of a cache directory that is not used, in [cachestate.StateStatus.DisabledReason].
const (
	// DisabledUnsafe is [ErrUnsafe]: a symbolic link, a file, a world-writable or unusable directory, or a
	// directory that holds foreign files and no VERSION.
	DisabledUnsafe = "unsafe"
	// DisabledLocked is [ErrLocked]: another process uses the directory.
	DisabledLocked = "locked"
	// DisabledForeignVersion is [ErrForeignVersion].
	DisabledForeignVersion = "foreign-version"
	// DisabledParentSync is [ErrParentSync]: a flush of a parent of the directory that was created failed.
	DisabledParentSync = "parent-sync"
	// DisabledError is any other failure to open the directory.
	DisabledError = "error"
)

// componentStatedir is the value of the component attribute of the lines of the store.
const componentStatedir = "statedir"

// Config configures a [Store].
type Config struct {
	// FS is the file system; nil is the real one ([NewOSFS]).
	FS FS
	// Dir is the cache directory. Required. A directory that does not exist is created with mode 0700. See
	// [OSFS] for the rules of an existing one.
	Dir string
	// MaxBytes bounds the bytes of objects on disk (the state file comes on top). Zero is
	// [cachestate.DefaultMaxTotalBytes], the cap on the current objects of the reader. When the current
	// objects do not fit, the stale ones are dropped first and then the current ones are kept in this order:
	// the contents already on disk are kept first and the rest of the budget goes to the new ones, smallest first;
	// such a save is a partial save, not an error.
	MaxBytes int64
	// MaxSnapshotBytes, MaxObjectBytes and MaxObjects bound what is read back (use the limits of the reader).
	// Zero selects [cachestate.DefaultMaxSnapshotBytes], [cachestate.DefaultMaxObjectBytes] and
	// [flagspec.DefaultMaxObjects]. A file above its bound is discarded without being read.
	MaxSnapshotBytes int64
	MaxObjectBytes   int64
	MaxObjects       int
}

// Store is a cache directory open for use. Build it with [New] (or [OpenOrDisable]), give [Store.Hooks] to the
// reader, run [Store.Run] on a goroutine, and call [Store.Close] after Run returned.
type Store struct {
	fsys    FS
	root    Root
	log     *slog.Logger
	changed chan struct{}
	wake    chan struct{}
	pending *job
	failed  *job
	disk    diskState
	// present is what a listing of objects/ found as regular files named by a checksum when the last write began: it
	// drives the budget priority. disk is the narrower knowledge that lets a write be skipped.
	present map[string]struct{}
	dir     string
	st      cachestate.StateStatus
	max     int64
	maxSnap int64
	maxObj  int64
	maxObjs int
	seq     uint64
	done    uint64
	mu      sync.Mutex
	ioMu    sync.Mutex
	writing bool
	layout  bool
	// legacy is set by a load that read the state file of earlier versions: the first save removes it.
	legacy bool
	closed bool
	// needReopen is set by a failed write: the next write opens the directory again and validates it.
	needReopen bool
	// parentLogged tells that the skipped flush of a parent was logged.
	parentLogged bool
}

// diskState is what the store knows to be on disk and durable. It is dropped after any failed write.
type diskState struct {
	objects map[string]struct{}
	digest  string
}

// New opens and locks the cache directory and checks that it is ours. It does not read the state: that is
// [Store.Hooks] Restore. The errors tell the caller what to do (see [OpenOrDisable]):
//
//   - [ErrUnsafe]: a symbolic link, a file, a world-writable directory, a directory the process cannot read, write
//     or lock, or a directory that has no VERSION and holds anything but our LOCK and temporary files. Nothing
//     was written.
//   - [ErrLocked]: another process or store holds the directory.
//   - [ErrForeignVersion]: VERSION names another layout version. Nothing was read, written or deleted.
//   - [ErrNoDir]: no directory configured.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.Dir == "" {
		return nil, ErrNoDir
	}

	fsys := cfg.FS
	if fsys == nil {
		fsys = NewOSFS()
	}

	logger := componentLogger(logctx.From(ctx))

	root, err := openOwned(logctx.With(ctx, logger), fsys, cfg.Dir)
	if err != nil {
		return nil, err
	}

	store := &Store{
		fsys: fsys, root: root, dir: cfg.Dir, log: logger, wake: make(chan struct{}, 1), changed: make(chan struct{}),
		max:     orDefault(cfg.MaxBytes, cachestate.DefaultMaxTotalBytes),
		maxSnap: orDefault(cfg.MaxSnapshotBytes, cachestate.DefaultMaxSnapshotBytes),
		maxObj:  orDefault(cfg.MaxObjectBytes, cachestate.DefaultMaxObjectBytes),
		maxObjs: int(orDefault(int64(cfg.MaxObjects), flagspec.DefaultMaxObjects)),
		disk:    diskState{objects: map[string]struct{}{}}, st: cachestate.StateStatus{Enabled: true},
	}

	store.noteParentSync(ctx, root, nil)

	return store, nil
}

func orDefault(value, fallback int64) int64 {
	if value <= 0 {
		return fallback
	}

	return value
}

// openRoot opens the path (with one more try when the flush of a parent failed: the opener remembers it) and
// refuses a layout name that is a symbolic link. It creates nothing in the directory.
func openRoot(fsys FS, dir string) (Root, error) { //nolint:ireturn // the FS seam returns an interface
	root, err := fsys.Open(dir)
	if errors.Is(err, ErrParentSync) {
		// the opener remembers the flush that failed: one more try costs nothing (the memory is the opener's, so
		// it lives as long as this opener; a fresh process cannot know, and treats an existing path as flushed)
		root, err = fsys.Open(dir)
	}

	if err != nil {
		return nil, wrapPermission(fmt.Errorf("statedir: %w", err))
	}

	for _, name := range []string{versionFile, lockFile, snapshotFile, legacyStateFile, objectsDir} {
		info, statErr := root.Lstat(name)
		if statErr == nil && info.Mode()&(fs.ModeSymlink|fs.ModeIrregular) != 0 {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = root.Close()

			return nil, fmt.Errorf("%w: %s is a symbolic link", ErrUnsafe, name)
		}
	}

	return root, nil
}

// componentLogger is the logger of the store: a child of the logger of the context that carries component=statedir (nil
// discards). The store logs closed codes, never paths or contents.
func componentLogger(logger *slog.Logger) *slog.Logger {
	return logctx.Component(nilguard.LoggerOrDiscard(logger), componentStatedir)
}

// openOwned is the one way to open a cache directory, for [New] and for a reopen by the writer. Nothing is created in
// a directory before it is known to be ours:
//
//  1. the directory is inspected read-only (no lock file, nothing written): a directory that is not ours is refused
//     here, and there is nothing to clean up;
//  2. only then the lock file is opened and the lock taken, and the directory is inspected again under the lock (it
//     may have changed between the two);
//  3. when that refuses, a lock file that this call created is removed (a lock file that was there stays), in the
//     order the system needs: where a file can be removed while it is locked (Unix) the file is removed first and
//     the lock released after, so no other opener can lock a file that is about to disappear; where it cannot
//     (Windows, which has no lock either) the lock file is closed first. A failure to remove it is logged at warn
//     level and never replaces the reason of the refusal.
func openOwned( //nolint:ireturn // the FS seam returns an interface
	ctx context.Context, fsys FS, dir string,
) (Root, error) {
	root, err := openRoot(fsys, dir)
	if err != nil {
		return nil, err
	}

	_, err = inspect(root)
	if err != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = root.Close()

		return nil, err
	}

	release, created, err := root.Lock()
	if err != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = root.Close()

		return nil, fmt.Errorf("statedir: lock: %w", err)
	}

	_, err = inspect(root)
	if err != nil {
		refuseLocked(ctx, root, release, created)

		return nil, err
	}

	return root, nil
}

// refuseLocked undoes a lock that was taken in a directory that turned out not to be ours.
func refuseLocked(ctx context.Context, root Root, release func() error, created bool) {
	unlinkHeld := root.UnlinkWhileLocked()

	var removeErr error

	if created && unlinkHeld {
		removeErr = root.Remove(lockFile)
	}

	//nolint:errcheck // best-effort lock release during teardown
	_ = release()

	if created && !unlinkHeld {
		removeErr = root.Remove(lockFile)
	}

	if removeErr != nil && !errors.Is(removeErr, fs.ErrNotExist) {
		logctx.From(ctx).
			LogAttrs(ctx, slog.LevelWarn, "cache directory: the lock file of a refused directory could not be removed",
				slog.String("reason", "lock-file"))
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	_ = root.Close()
}

// isOurVersion tells whether the content of a VERSION file is the layout of this package: the current one or the one
// of earlier versions.
func isOurVersion(content []byte) bool {
	return string(content) == versionContent || string(content) == legacyVersionContent
}

// inspect tells whether the directory is ours. It reports whether VERSION is there (and ours); without VERSION the
// directory must hold nothing but our LOCK and temporary files, else it is not ours.
func inspect(root Root) (bool, error) {
	// a second reader of the directory may be writing it (a system without a lock): a VERSION that appears between
	// the read and the listing is read again, once, because the listing then shows its layout
	for attempt := 0; ; attempt++ {
		version, err := root.ReadFile(versionFile, versionLimit)

		switch {
		case err == nil && isOurVersion(version):
			return true, nil
		case err == nil:
			return false, ErrForeignVersion
		case errors.Is(err, ErrNotRegular), errors.Is(err, ErrFileTooLarge):
			return false, fmt.Errorf("%w: VERSION is not a version file", ErrUnsafe)
		case !errors.Is(err, fs.ErrNotExist):
			return false, wrapPermission(fmt.Errorf("statedir: read layout version: %w", err))
		}

		names, listErr := root.ReadDir(".")
		if listErr != nil {
			return false, wrapPermission(fmt.Errorf("statedir: list directory: %w", listErr))
		}

		if attempt == 0 && slices.Contains(names, versionFile) {
			continue
		}

		for _, name := range names {
			if name != lockFile && !isOurTmp(name) {
				return false, fmt.Errorf("%w: it holds files that are not ours and no VERSION", ErrUnsafe)
			}
		}

		return false, nil
	}
}

// OpenOrDisable is [New] with the policy the relay uses: when the directory is refused ([ErrUnsafe], [ErrLocked],
// [ErrForeignVersion], or any other failure) the relay runs without a cache directory and never fails to start.
// It logs once at error level, and returns hooks that only report the refusal in the status
// ([cachestate.StateStatus.Restore] is [cachestate.RestoreDisabled] and DisabledReason is one of the
// Disabled* codes), so the restore metric shows it. The store is nil then, and the reason is not empty.
func OpenOrDisable(ctx context.Context, cfg Config) (*Store, cachestate.Hooks, string) {
	store, err := New(ctx, cfg)
	if err == nil {
		hooks := store.Hooks()

		return store, hooks, ""
	}

	reason := DisabledError

	switch {
	case errors.Is(err, ErrUnsafe):
		reason = DisabledUnsafe
	case errors.Is(err, ErrLocked):
		reason = DisabledLocked
	case errors.Is(err, ErrForeignVersion):
		reason = DisabledForeignVersion
	case errors.Is(err, ErrParentSync):
		reason = DisabledParentSync
	}

	componentLogger(logctx.From(ctx)).LogAttrs(ctx, slog.LevelError,
		"cache directory refused: the relay runs without one", slog.String("reason", reason))

	status := cachestate.StateStatus{Restore: cachestate.RestoreDisabled, DisabledReason: reason}

	return nil, cachestate.Hooks{StateStatus: func() cachestate.StateStatus { return status }}, reason
}

// Hooks returns the hooks of the reader: Restore, Save, Retry and StateStatus.
func (s *Store) Hooks() cachestate.Hooks {
	return cachestate.Hooks{Restore: s.restore, Save: s.save, Retry: s.retry, StateStatus: s.status}
}

// Close releases the directory and its lock. Call it after [Store.Run] returned. A second call does nothing.
func (s *Store) Close() error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()

	if s.closed || s.root == nil {
		return nil
	}

	s.closed = true

	err := s.root.Close()
	if err != nil {
		return fmt.Errorf("statedir: close: %w", err)
	}

	return nil
}

// Run is the writer: it writes the snapshots queued by Save, one at a time, newest first (an older one that was
// not written yet is replaced). It returns when ctx is done, after it wrote what is queued.
func (s *Store) Run(ctx context.Context) {
	logCtx := logctx.With(context.WithoutCancel(ctx), s.log)

	for {
		s.drain(logCtx)

		select {
		case <-ctx.Done():
			s.drain(logCtx)

			return
		case <-s.wake:
		}
	}
}

// Flush returns when the writer is done with everything saved before the call: written, failed (the failure is in
// [cachestate.StateStatus]: Flush does not report it) or replaced by a newer snapshot. It needs [Store.Run]
// running; ctx bounds the wait.
func (s *Store) Flush(ctx context.Context) error {
	s.mu.Lock()
	target := s.seq

	for s.done < target {
		changed := s.changed
		s.mu.Unlock()

		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("statedir: flush: %w", ctx.Err())
		}

		s.mu.Lock()
	}

	s.mu.Unlock()

	return nil
}

// noteParentSync records in the status that the flush of a parent was skipped (once, with a warning that names the
// directory) or is pending after a failed open.
func (s *Store) noteParentSync(ctx context.Context, root Root, openErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case errors.Is(openErr, ErrParentSync):
		s.st.ParentSync = cachestate.ParentSyncPending
	case s.st.ParentSync == cachestate.ParentSyncPending && openErr == nil:
		s.st.ParentSync = ""
	}

	if root == nil || root.ParentSync() != cachestate.ParentSyncSkipped {
		return
	}

	s.st.ParentSync = cachestate.ParentSyncSkipped

	if !s.parentLogged {
		s.parentLogged = true

		s.log.LogAttrs(
			ctx,
			slog.LevelWarn,
			"cache directory: its parent could not be flushed (permission): after a power loss the directory may be missing",
			slog.String("path", s.dir),
		)
	}
}

func (s *Store) status() cachestate.StateStatus {
	s.mu.Lock()
	defer s.mu.Unlock()

	status := s.st
	status.Pending = s.pending != nil || s.writing

	return status
}

func (s *Store) drain(ctx context.Context) {
	for {
		s.mu.Lock()
		job := s.pending
		s.pending = nil
		s.writing = job != nil
		s.mu.Unlock()

		if job == nil {
			return
		}

		res := s.guardedWrite(ctx, job)

		s.mu.Lock()
		s.recordOutcome(job, res)
		close(s.changed)
		s.changed = make(chan struct{})
		s.mu.Unlock()

		if res.reason != "" {
			s.log.LogAttrs(ctx, slog.LevelWarn, "cache directory: save failed, polling goes on",
				slog.String("reason", res.reason))
		}
	}
}

// recordOutcome updates save statistics and tracks the last failed job. The caller holds s.mu.
func (s *Store) recordOutcome(job *job, res outcome) {
	s.writing = false
	s.done = job.seq

	if !res.written {
		s.failed = nil

		return
	}

	s.st.Saves++
	s.st.LastSave = clock.Now()
	s.st.LastSaveError = res.reason
	s.st.LastSavePartial = res.partial

	if res.partial {
		s.st.PartialSaves++
	}

	if res.reason == "" {
		s.failed = nil

		return
	}

	s.st.SaveErrors++

	if s.pending == nil {
		s.failed = job
	}
}

// retry re-queues the last failed snapshot, if any, and wakes the writer. It is a no-op when no save failed
// or a write is already queued or running.
func (s *Store) retry() {
	s.mu.Lock()
	if s.failed == nil || s.pending != nil || s.writing {
		s.mu.Unlock()

		return
	}

	job := s.failed
	s.failed = nil
	s.seq++
	job.seq = s.seq
	s.pending = job
	s.mu.Unlock()

	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// guardedWrite is [Store.write] under a recover: the unit of work of the writer is one job. A panic is a failed save
// (counted as one, reason io): the directory is opened and validated again by the next write, and the writer takes the
// next job, so the polling goes on and Flush callers are released.
func (s *Store) guardedWrite(ctx context.Context, job *job) outcome {
	var res outcome

	perr := panicguard.Call(ctx, "cache directory save", func() { res = s.write(ctx, job) })
	if perr != nil {
		s.ioMu.Lock()
		s.needReopen = true
		s.ioMu.Unlock()

		return outcome{written: true, reason: ReasonIO}
	}

	return res
}

// reasonOf maps an error of the file system to a closed code.
func reasonOf(err error) string {
	switch {
	case isNoSpace(err):
		return ReasonNoSpace
	case errors.Is(err, ErrUnsafe), errors.Is(err, ErrForeignVersion):
		return ReasonUnsafe
	case errors.Is(err, fs.ErrPermission), isReadOnly(err):
		return ReasonDenied
	}

	return ReasonIO
}
