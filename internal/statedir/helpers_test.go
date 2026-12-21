package statedir_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	stateDirName  = "state"
	versionName   = "VERSION"
	snapshotName  = "snapshot.json"
	snapshotOne   = "snapshot-1"
	opCreate      = "create"
	etagOne       = `"e1"`
	contentAlpha  = "alpha"
	contentBeta   = "beta"
	contentShared = "shared"
	contentAAAA   = "aaaa"
	etagTwo       = `"e2"`
	etagB         = `"eB"`
	snapshotTwo   = "snapshot-2"
	snapshotB     = "snapshot-B"
	keepName      = "keep"
	notesName     = "notes.txt"
	foreignLayout = "semaphore-snapshot-state 2\n"
	foreignTmp    = ".tmp-abc"
	tmpLeftover   = ".tmp-0123456789abcdef"
	tmpUserObject = "objects/.tmp-user"
	notesObject   = "objects/notes.txt"
	opClose       = "close"
	opLock        = "lock"
	opUnlock      = "unlock"
	opRemoveLock  = "remove LOCK"
	levelError    = "level=ERROR"
	opCreateObj   = "create objects/"
	opRenameMan   = "rename snapshot.json"
)

// wait bounds every wait of a test: a missing event fails the test instead of hanging it.
const wait = 10 * time.Second

const lockName = "LOCK"

var errCrash = errors.New("simulated crash")

// running is a store with its writer running.
type running struct {
	t      testing.TB
	store  *statedir.Store
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

// wantRestored is the expected restore of a saved persist.
type wantRestored struct {
	etag     string
	snapshot string
	objects  []string
	// nothing tells that no result at all (nil) is expected: an empty result is not nothing
	nothing bool
}

// inode is a file: the data the running process sees and the data that survives a power loss (what was
// synced).
type inode struct {
	data    []byte
	durable []byte
}

// memDisk is the persistent part of the in-memory file system: it survives the stores opened on it. It models
// durability: file data is durable after File.Sync, a directory entry (create, rename, remove) after SyncDir of its
// directory. powerLoss returns the disk as it is after a power cut: only what is durable.
type memDisk struct {
	live      map[string]*inode
	durable   map[string]*inode
	dirs      map[string]bool
	irregular map[string]bool
	locked    bool
	mu        sync.Mutex
}

// faults decides which mutating step of a store fails. Steps are counted from 1 over: create, write, sync,
// close, rename, remove, syncdir and mkdir. With crash set, every step from the failing one on fails, as if the
// process had died there.
type faults struct {
	err        error
	gate       func(op string)
	failRead   map[string]error
	failRemove map[string]error
	ops        []string
	steps      int
	failAt     int
	crash      bool
	mu         sync.Mutex
}

// memFS is a statedir.FS on a memDisk. noLock makes Lock a no-op, as on a system without flock.
type memFS struct {
	removeLockErr error
	disk          *memDisk
	faults        *faults
	beforeList    func()
	// afterLock runs once, right after a lock was taken: a change between the two inspections of the directory.
	afterLock  func()
	parentSync string
	lockOps    []string
	lockMu     sync.Mutex
	failOpens  atomic.Int32
	opens      atomic.Int32
	existFirst atomic.Int32
	// unlinkHeld is the variant of the system: a lock file is removed while it is locked (true, Unix) or after the
	// lock was released (false, Windows).
	unlinkHeld bool
	noLock     bool
}

type memRoot struct {
	fsys   *memFS
	locked bool
	closed bool
}

type memInfo struct {
	name string
	mode fs.FileMode
}

type memFile struct {
	root *memRoot
	ino  *inode
	name string
}

// noSyncOSFS wraps statedir.NewOSFS with no-op directory and file syncs.
// Every real [os.Root], flock, permission, symlink, FIFO, rename, and remove check still runs
// against the kernel without serializing parallel saveAndFlush subtests through ext4 journal commits.
// Real fsync paths remain exercised by TestOS_RoundTripAndModes and
// TestOS_AParentThatCannotBeReadDoesNotDisableThePersistence.
type noSyncOSFS struct {
	inner statedir.OSFS
}

type noSyncRoot struct {
	statedir.Root
}

type noSyncFile struct {
	statedir.File
}

// persistOf is what the reader hands to Save: an accepted snapshot with its ETag and the ok objects.
func persistOf(etag, snapshot string, ok ...string) cachestate.Persist {
	objects := map[string]cachestate.ObjectState{}

	for i, content := range ok {
		objects[fmt.Sprintf("ok-%d", i)] = stateOf(cachestate.StateOK, content)
	}

	return cachestate.Persist{
		State: &cachestate.Snapshot{Generation: 1, Channel: "stable", Objects: objects},
		ETag:  etag, Snapshot: []byte(snapshot),
	}
}

func stateOf(state cachestate.State, content string) cachestate.ObjectState {
	return cachestate.ObjectState{
		Kind: "flags", Format: "json", Checksum: flagspec.ChecksumOf([]byte(content)), State: state,
		Bytes: []byte(content),
	}
}

// withStale adds stale objects (the earlier content a failed name still carries).
func withStale(p cachestate.Persist, stale ...string) cachestate.Persist {
	for i, content := range stale {
		p.State.Objects[fmt.Sprintf("stale-%d", i)] = stateOf(cachestate.StateStale, content)
	}

	return p
}

// withMissing adds an object that never loaded: no bytes, nothing to save.
func withMissing(p cachestate.Persist) cachestate.Persist {
	p.State.Objects["missing"] = cachestate.ObjectState{State: cachestate.StateMissing}

	return p
}

func sumOf(content string) string { return flagspec.ChecksumOf([]byte(content)).Value }

func objectFile(content string) string { return "objects/" + sumOf(content) }

// openStore opens a store; a logger, when given, is the one of the context that the store is opened with.
func openStore(tb testing.TB, fsys statedir.FS, cfg statedir.Config, loggers ...*slog.Logger) *running {
	tb.Helper()

	cfg.FS = fsys
	if cfg.Dir == "" {
		cfg.Dir = stateDirName
	}

	openCtx := tb.Context()
	if len(loggers) > 0 {
		openCtx = logctx.With(openCtx, loggers[0])
	}

	store, err := statedir.New(openCtx, cfg)
	require.NoError(tb, err)

	ctx, cancel := context.WithCancel(tb.Context())
	run := &running{t: tb, store: store, cancel: cancel, done: make(chan struct{})}

	go func() {
		store.Run(ctx)
		close(run.done)
	}()

	tb.Cleanup(run.close)

	return run
}

// close stops the writer and releases the directory; it may be called more than once.
func (r *running) close() {
	r.once.Do(func() {
		r.cancel()

		select {
		case <-r.done:
			require.NoError(r.t, r.store.Close())
		case <-time.After(wait):
			assert.Fail(r.t, "Run did not return")
		}
	})
}

// saveAndFlush saves and waits until it is written.
func (r *running) saveAndFlush(p cachestate.Persist) {
	r.t.Helper()

	r.store.Hooks().Save(p)
	r.flush()
}

// saveAndFlushAsserting is saveAndFlush for a goroutine other than the one of the test: it never stops the test.
func (r *running) saveAndFlushAsserting(p cachestate.Persist) {
	r.store.Hooks().Save(p)

	ctx, cancel := context.WithTimeout(r.t.Context(), wait)
	defer cancel()

	assert.NoError(r.t, r.store.Flush(ctx))
}

func (r *running) flush() {
	r.t.Helper()

	ctx, cancel := context.WithTimeout(r.t.Context(), wait)
	defer cancel()

	require.NoError(r.t, r.store.Flush(ctx))
}

// restoreOf is what a new store on the same disk restores, and its status.
func restoreOf(
	tb testing.TB,
	fsys statedir.FS,
) (*cachestate.Restored, cachestate.StateStatus, error) {
	tb.Helper()

	store, err := statedir.New(tb.Context(), statedir.Config{FS: fsys, Dir: stateDirName})
	require.NoError(tb, err)

	defer func() { require.NoError(tb, store.Close()) }()

	restored, err := store.Hooks().Restore(tb.Context())

	return restored, store.Hooks().StateStatus(), err
}

// nothingRestored is the expectation of a restore that returns no result.
func nothingRestored() wantRestored { return wantRestored{nothing: true} }

func assertRestored(tb testing.TB, want wantRestored, got *cachestate.Restored) {
	tb.Helper()

	require.NotNil(tb, got)
	assert.Equal(tb, want.etag, got.ETag)
	assert.Equal(tb, want.snapshot, string(got.Snapshot))

	contents := make([]string, 0, len(got.Objects))

	for _, content := range got.Objects {
		contents = append(contents, string(content))
	}

	assert.ElementsMatch(tb, want.objects, contents)
}

func statedirConfig() statedir.Config { return statedir.Config{} }

func fixedNow() time.Time { return clocktest.Instant() }

// summaryOf is what a restore returned, as the expectation type: the zero value when nothing was restored. The
// object contents are sorted.
func summaryOf(restored *cachestate.Restored) wantRestored {
	if restored == nil {
		return nothingRestored()
	}

	var contents []string

	for _, content := range restored.Objects {
		contents = append(contents, string(content))
	}

	slices.Sort(contents)

	return wantRestored{etag: restored.ETag, snapshot: string(restored.Snapshot), objects: contents}
}

// assertRestore checks what a restore returned: the error, that a result and an error never come together, and
// the result itself, with nil and empty told apart.
func assertRestore(t *testing.T, want wantRestored, wantErr error, restored *cachestate.Restored, err error) {
	t.Helper()

	require.ErrorIs(t, err, wantErr)
	assert.Equal(t, err != nil, restored == nil, "a result and an error never come together")
	assert.Equal(t, want.sorted(), summaryOf(restored))
}

// sorted returns the expectation with its object contents in order, as summaryOf gives them.
func (w wantRestored) sorted() wantRestored {
	w.objects = slices.Sorted(slices.Values(w.objects))

	return w
}

func newMemDisk() *memDisk {
	return &memDisk{
		live: map[string]*inode{}, durable: map[string]*inode{}, dirs: map[string]bool{".": true},
		irregular: map[string]bool{},
	}
}

func (d *memDisk) names() []string {
	d.mu.Lock()
	defer d.mu.Unlock()

	out := slices.AppendSeq(make([]string, 0, len(d.live)), maps.Keys(d.live))

	slices.Sort(out)

	return out
}

func (d *memDisk) read(name string) ([]byte, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	ino, ok := d.live[name]
	if !ok {
		return nil, false
	}

	return append([]byte(nil), ino.data...), true
}

// write puts a file on the disk as if it had been there for ever (durable).
func (d *memDisk) write(name string, data []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()

	ino := &inode{data: append([]byte(nil), data...), durable: append([]byte(nil), data...)}
	d.live[name], d.durable[name] = ino, ino
	d.dirs[path.Dir(name)] = true
}

func (d *memDisk) remove(name string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	delete(d.live, name)
	delete(d.durable, name)
}

// removeDir removes a directory and every file in it.
func (d *memDisk) removeObjectsDir() {
	const name = "objects"

	d.mu.Lock()
	defer d.mu.Unlock()

	for file := range d.live {
		if strings.HasPrefix(file, name+"/") {
			delete(d.live, file)
			delete(d.durable, file)
		}
	}

	delete(d.dirs, name)
}

// powerLoss is the disk after a power cut: the durable entries with their synced data (an entry whose data was
// never synced is an empty file), nothing else.
func (d *memDisk) powerLoss() *memDisk {
	d.mu.Lock()
	defer d.mu.Unlock()

	lost := newMemDisk()
	maps.Copy(lost.dirs, d.dirs)

	for name, ino := range d.durable {
		data := append([]byte(nil), ino.durable...)
		kept := &inode{data: data, durable: data}
		lost.live[name], lost.durable[name] = kept, kept
	}

	return lost
}

// step returns the error of this step and whether it is the failing one.
func (f *faults) step(kind, name string) (bool, error) {
	f.mu.Lock()
	gate := f.gate
	f.steps++
	f.ops = append(f.ops, kind+" "+name)
	failing := f.failAt != 0 && f.steps == f.failAt
	after := f.crash && f.failAt != 0 && f.steps > f.failAt
	err := f.err
	f.mu.Unlock()

	if gate != nil {
		gate(kind)
	}

	if err == nil {
		err = errCrash
	}

	if failing {
		return true, err
	}

	if after {
		return false, errCrash
	}

	return false, nil
}

func (f *faults) readErr(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.failRead[name]
}

func (f *faults) removeErr(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.failRemove[name]
}

func (f *faults) count(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	count := 0

	for _, entry := range f.ops {
		if strings.HasPrefix(entry, prefix) {
			count++
		}
	}

	return count
}

func (f *faults) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ops, f.steps = nil, 0
}

func (m *memFS) Open(string) (statedir.Root, error) { //nolint:ireturn // implements the FS seam
	if m.failOpens.Add(-1) >= 0 {
		return nil, errNotAvailable
	}

	m.opens.Add(1)

	return &memRoot{fsys: m}, nil
}

func (r *memRoot) Lock() (func() error, bool, error) {
	r.fsys.noteLockOp(opLock)

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	// the lock file of the memory file system is virtual: it exists when a test put it on the disk
	_, existed := dsk.live[lockName]
	created := !existed

	if !r.fsys.noLock {
		if dsk.locked {
			return nil, false, statedir.ErrLocked
		}

		dsk.locked, r.locked = true, true
	}

	if hook := r.fsys.takeAfterLock(); hook != nil {
		dsk.mu.Unlock()
		hook()
		dsk.mu.Lock()
	}

	return r.unlock, created, nil
}

func (r *memRoot) Close() error {
	r.fsys.noteLockOp(opClose)

	r.closed = true

	if r.locked {
		dsk := r.disk()
		dsk.mu.Lock()
		dsk.locked = false
		dsk.mu.Unlock()

		r.locked = false
	}

	return nil
}

func (r *memRoot) ReadFile(name string, limit int64) ([]byte, error) {
	if r.closed {
		return nil, os.ErrClosed
	}

	err := r.fsys.faults.readErr(name)
	if err != nil {
		return nil, err
	}

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	ino, ok := dsk.live[name]

	switch {
	case !ok:
		return nil, &fs.PathError{Op: "read", Path: name, Err: fs.ErrNotExist}
	case dsk.irregular[name]:
		return nil, statedir.ErrNotRegular
	case int64(len(ino.data)) > limit:
		return nil, statedir.ErrFileTooLarge
	}

	return append([]byte(nil), ino.data...), nil
}

func (i memInfo) Name() string { return i.name }

func (memInfo) Size() int64 { return 0 }

func (i memInfo) Mode() fs.FileMode { return i.mode }

func (memInfo) ModTime() time.Time { return time.Time{} }

func (i memInfo) IsDir() bool { return i.mode.IsDir() }

func (memInfo) Sys() any { return nil }

func (r *memRoot) Lstat(name string) (fs.FileInfo, error) {
	if r.closed {
		return nil, os.ErrClosed
	}

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	if _, ok := dsk.live[name]; ok {
		return memInfo{name: name, mode: 0o600}, nil
	}

	if dsk.dirs[name] {
		return memInfo{name: name, mode: fs.ModeDir | 0o700}, nil
	}

	return nil, &fs.PathError{Op: "lstat", Path: name, Err: fs.ErrNotExist}
}

func (r *memRoot) Create(name string) (statedir.File, error) { //nolint:ireturn // implements the FS seam
	if r.closed {
		return nil, os.ErrClosed
	}

	_, err := r.fsys.faults.step(opCreate, name)
	if err != nil {
		return nil, err
	}

	if r.fsys.existFirst.Add(-1) >= 0 {
		return nil, &fs.PathError{Op: opCreate, Path: name, Err: fs.ErrExist}
	}

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	if _, ok := dsk.live[name]; ok {
		return nil, &fs.PathError{Op: opCreate, Path: name, Err: fs.ErrExist}
	}

	if !dsk.dirs[path.Dir(name)] {
		return nil, &fs.PathError{Op: "create", Path: name, Err: fs.ErrNotExist}
	}

	ino := &inode{}
	dsk.live[name] = ino

	return &memFile{root: r, ino: ino, name: name}, nil
}

func (f *memFile) Write(data []byte) (int, error) {
	failing, err := f.root.fsys.faults.step("write", f.name)
	if err != nil {
		if failing {
			// a torn write: the first half reached the file
			half := len(data) / 2
			f.append(data[:half])

			return half, err
		}

		return 0, err
	}

	f.append(data)

	return len(data), nil
}

func (f *memFile) Sync() error {
	_, err := f.root.fsys.faults.step("sync", f.name)
	if err != nil {
		return err
	}

	dsk := f.root.disk()
	dsk.mu.Lock()

	f.ino.durable = append([]byte(nil), f.ino.data...)
	dsk.mu.Unlock()

	return nil
}

func (f *memFile) Close() error {
	_, err := f.root.fsys.faults.step("close", f.name)

	return err
}

func (f *memFile) append(data []byte) {
	dsk := f.root.disk()
	dsk.mu.Lock()

	f.ino.data = append(f.ino.data, data...)
	dsk.mu.Unlock()
}

func (r *memRoot) Rename(oldname, newname string) error {
	if r.closed {
		return os.ErrClosed
	}

	_, err := r.fsys.faults.step("rename", newname)
	if err != nil {
		return err
	}

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	ino, ok := dsk.live[oldname]
	if !ok {
		return &fs.PathError{Op: "rename", Path: oldname, Err: fs.ErrNotExist}
	}

	delete(dsk.live, oldname)
	dsk.live[newname] = ino

	return nil
}

func (r *memRoot) Remove(name string) error {
	if r.closed {
		return os.ErrClosed
	}

	if name == lockName {
		r.fsys.noteLockOp(opRemoveLock)

		return r.fsys.removeLockErr // the lock of the memory file system is not a file
	}

	_, err := r.fsys.faults.step("remove", name)
	if err != nil {
		return err
	}

	err = r.fsys.faults.removeErr(name)
	if err != nil {
		return err
	}

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	if _, ok := dsk.live[name]; !ok {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
	}

	delete(dsk.live, name)

	return nil
}

func (r *memRoot) ReadDir(name string) ([]string, error) {
	if r.closed {
		return nil, os.ErrClosed
	}

	err := r.fsys.faults.readErr(name + "/")
	if err != nil {
		return nil, err
	}

	if hook := r.fsys.takeBeforeList(); hook != nil && name == "." {
		hook()
	}

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	if !dsk.dirs[name] {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrNotExist}
	}

	var out []string

	for file := range dsk.live {
		if path.Dir(file) == name {
			out = append(out, path.Base(file))
		}
	}

	for dir := range dsk.dirs {
		if dir != "." && path.Dir(dir) == name {
			out = append(out, path.Base(dir))
		}
	}

	return out, nil
}

func (r *memRoot) MkdirAll(name string) error {
	if r.closed {
		return os.ErrClosed
	}

	_, err := r.fsys.faults.step("mkdir", name)
	if err != nil {
		return err
	}

	dsk := r.disk()
	dsk.mu.Lock()
	dsk.dirs[name] = true
	dsk.mu.Unlock()

	return nil
}

// SyncDir makes the entries of a directory durable: what is there now stays, what was removed stays removed.
func (r *memRoot) SyncDir(name string) error {
	if r.closed {
		return os.ErrClosed
	}

	_, err := r.fsys.faults.step("syncdir", name)
	if err != nil {
		return err
	}

	dsk := r.disk()
	dsk.mu.Lock()
	defer dsk.mu.Unlock()

	for file := range dsk.durable {
		if path.Dir(file) == name {
			if _, ok := dsk.live[file]; !ok {
				delete(dsk.durable, file)
			}
		}
	}

	for file, ino := range dsk.live {
		if path.Dir(file) == name {
			dsk.durable[file] = ino
		}
	}

	return nil
}

// UnlinkWhileLocked is the variant of the system that the test plays.
func (r *memRoot) UnlinkWhileLocked() bool { return r.fsys.unlinkHeld }

// Exclusive tells that the lock is really held: not when the file system has none.
func (r *memRoot) Exclusive() bool { return !r.fsys.noLock && r.locked }

func (m *memFS) takeAfterLock() func() {
	m.lockMu.Lock()
	defer m.lockMu.Unlock()

	hook := m.afterLock
	m.afterLock = nil

	return hook
}

func (m *memFS) takeBeforeList() func() {
	m.lockMu.Lock()
	defer m.lockMu.Unlock()

	hook := m.beforeList
	m.beforeList = nil

	return hook
}

func (m *memFS) noteLockOp(op string) {
	m.lockMu.Lock()
	defer m.lockMu.Unlock()

	m.lockOps = append(m.lockOps, op)
}

func (m *memFS) takeLockOps() []string {
	m.lockMu.Lock()
	defer m.lockMu.Unlock()

	out := m.lockOps
	m.lockOps = nil

	return out
}

// ParentSync implements the optional report of the flush of the parents.
func (r *memRoot) ParentSync() string { return r.fsys.parentSync }

// unlock releases the lock, as the real one does by closing the lock file.
func (r *memRoot) unlock() error {
	r.fsys.noteLockOp(opUnlock)

	if r.locked {
		dsk := r.disk()
		dsk.mu.Lock()
		dsk.locked = false
		dsk.mu.Unlock()

		r.locked = false
	}

	return nil
}

func (r *memRoot) disk() *memDisk { return r.fsys.disk }

func newNoSyncOSFS() noSyncOSFS {
	inner := statedir.NewOSFS()
	inner.SyncDir = func(string) error { return nil }
	inner.FlushDir = func(*os.File) error { return nil }

	return noSyncOSFS{inner: inner}
}

func (n noSyncOSFS) Open(dir string) (statedir.Root, error) { //nolint:ireturn // implements the FS seam
	root, err := n.inner.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("no-sync open: %w", err)
	}

	return noSyncRoot{Root: root}, nil
}

func (r noSyncRoot) Create(name string) (statedir.File, error) { //nolint:ireturn // implements the Root seam
	file, err := r.Root.Create(name)
	if err != nil {
		return nil, fmt.Errorf("no-sync create: %w", err)
	}

	return noSyncFile{File: file}, nil
}

func (noSyncFile) Sync() error { return nil }
