//go:build unix

package statedir_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/statedir"
)

const outsideContent = "outside"

var errStepMissing = errors.New("a step of the arrangement did not happen")

// refusalCause is a directory that is not ours: prepare makes it at path and returns the paths whose whole trees
// must be the same after the refusal.
type refusalCause struct {
	prepare    func(t *testing.T, path string) []string
	name       string
	wantErr    error
	wantReason string
}

// refusal is what happened when a directory that is not ours was opened: the error, and the trees of the watched
// paths before and after.
type refusal struct {
	err    error
	before map[string]string
	after  map[string]string
}

// refusalMode is a way to open a cache directory that is refused.
type refusalMode struct {
	attempt func(t *testing.T, path string, cause refusalCause) refusal
	name    string
}

// hookedFS is the file system of the process with two hooks on the lock of its roots: afterLock runs when a lock was
// taken, before Lock returns, and afterRelease when it was released. Each runs at most once.
type hookedFS struct {
	afterLock    func()
	afterRelease func()
	inner        statedir.OSFS
}

type hookedRoot struct {
	statedir.Root

	fs       *hookedFS
	locked   sync.Once
	released sync.Once
}

// TestOS_RestoreDiscardsIrregularFilesWithoutBlocking puts a FIFO, a symbolic link, a directory and a sparse file
// of a terabyte where a snapshot copy or an object is expected. A FIFO that is opened blocks until a writer comes:
// the restore must return, with the file discarded, and must not read the sparse file.
func TestOS_RestoreDiscardsIrregularFilesWithoutBlocking(t *testing.T) {
	t.Parallel()

	const terabyte = 1 << 40

	objectVictim := func(dir string) string { return filepath.Join(dir, "objects", sumOf(contentBeta)) }
	snapshotVictim := func(dir string) string { return filepath.Join(dir, snapshotName) }
	onlyAlpha := wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}}

	tests := []struct {
		replace      func(t *testing.T, name string)
		victim       func(dir string) string
		wantErr      error
		name         string
		wantRestore  string
		wantRestored wantRestored
	}{
		{
			name: "a FIFO", victim: objectVictim, wantRestore: cachestate.RestorePartial, wantRestored: onlyAlpha,
			replace: func(t *testing.T, name string) {
				t.Helper()
				require.NoError(t, syscall.Mkfifo(name, 0o600))
			},
		},
		{
			name:         "a symbolic link to a file that is fine",
			victim:       objectVictim,
			wantRestore:  cachestate.RestorePartial,
			wantRestored: onlyAlpha,
			replace: func(t *testing.T, name string) {
				t.Helper()

				target := filepath.Join(filepath.Dir(name), "target")
				require.NoError(t, os.WriteFile(target, []byte("x"), 0o600))
				require.NoError(t, os.Symlink(target, name))
			},
		},
		{
			name:         "a directory",
			victim:       objectVictim,
			wantRestore:  cachestate.RestorePartial,
			wantRestored: onlyAlpha,
			replace: func(t *testing.T, name string) {
				t.Helper()
				require.NoError(t, os.Mkdir(name, 0o700))
			},
		},
		{
			name:         "a sparse file of a terabyte",
			victim:       objectVictim,
			wantRestore:  cachestate.RestorePartial,
			wantRestored: onlyAlpha,
			replace: func(t *testing.T, name string) {
				t.Helper()
				require.NoError(t, os.WriteFile(name, nil, 0o600))
				require.NoError(t, os.Truncate(name, terabyte))
			},
		},
		{
			name:         "a FIFO as the snapshot copy",
			victim:       snapshotVictim,
			wantErr:      cachestate.ErrNothingRestored,
			wantRestored: nothingRestored(),
			wantRestore:  cachestate.RestoreEmpty,
			replace: func(t *testing.T, name string) {
				t.Helper()
				require.NoError(t, syscall.Mkfifo(name, 0o600))
			},
		},
		{
			name:         "a sparse file of a terabyte as the snapshot copy",
			victim:       snapshotVictim,
			wantErr:      cachestate.ErrNothingRestored,
			wantRestored: nothingRestored(),
			wantRestore:  cachestate.RestoreEmpty,
			replace: func(t *testing.T, name string) {
				t.Helper()
				require.NoError(t, os.WriteFile(name, nil, 0o600))
				require.NoError(t, os.Truncate(name, terabyte))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "state")
			run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentBeta))
			run.close()

			victim := tt.victim(dir)

			require.NoError(t, os.Remove(victim))
			tt.replace(t, victim)

			store, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
			require.NoError(t, err)

			// no deferred Close: a restore that blocks on a FIFO holds the store, and the test must fail, not hang
			type result struct {
				restored *cachestate.Restored
				err      error
			}

			done := make(chan result, 1)

			go func() {
				restored, restoreErr := store.Hooks().Restore(t.Context())
				done <- result{restored, restoreErr}
			}()

			select {
			case got := <-done:
				require.NoError(t, store.Close())
				assert.Equal(t, tt.wantRestore, store.Hooks().StateStatus().Restore)

				assertRestore(t, tt.wantRestored, tt.wantErr, got.restored, got.err)
			case <-time.After(wait):
				require.FailNow(t, "the restore blocked on an irregular file")
			}
		})
	}
}

func TestOS_RoundTripAndModes(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "nested", "state")

	run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentBeta))
	run.close()

	tests := []struct {
		name     string
		path     string
		wantMode fs.FileMode
	}{
		{"the directory is private", dir, fs.ModeDir | 0o700},
		{"the objects directory is private", filepath.Join(dir, "objects"), fs.ModeDir | 0o700},
		{"the snapshot copy", filepath.Join(dir, snapshotName), 0o600},
		{"the version file", filepath.Join(dir, versionName), 0o600},
		{"the lock file", filepath.Join(dir, "LOCK"), 0o600},
		{"an object", filepath.Join(dir, "objects", sumOf(contentAlpha)), 0o600},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.wantMode, modeOf(t, tt.path), tt.name)
	}

	entries, err := os.ReadDir(filepath.Join(dir, "objects"))
	require.NoError(t, err)
	assert.Len(t, entries, 2, "no temporary file is left behind")

	store, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
	require.NoError(t, err)

	defer func() { require.NoError(t, store.Close()) }()

	restored, err := store.Hooks().Restore(t.Context())
	require.NoError(t, err)
	assertRestored(
		t,
		wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha, contentBeta}},
		restored,
	)
}

func TestOS_AcceptsOrRefusesAnExistingDirectoryByItsMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		mode     fs.FileMode
		wantMode fs.FileMode
	}{
		{name: "private", mode: 0o700, wantMode: fs.ModeDir | 0o700},
		{name: "group-writable, as a Kubernetes fsGroup volume", mode: 0o770, wantMode: fs.ModeDir | 0o770},
		{name: "readable by everybody", mode: 0o755, wantMode: fs.ModeDir | 0o755},
		{name: "writable by everybody", mode: 0o777, wantErr: statedir.ErrUnsafe, wantMode: fs.ModeDir | 0o777},
		{name: "writable by others", mode: 0o702, wantErr: statedir.ErrUnsafe, wantMode: fs.ModeDir | 0o702},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "state")
			require.NoError(t, os.Mkdir(dir, 0o700))
			require.NoError(t, os.Chmod(dir, tt.mode))

			store, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
			require.ErrorIs(t, err, tt.wantErr)

			if store != nil {
				require.NoError(t, store.Close())
			}

			assert.Equal(t, tt.wantMode, modeOf(t, dir), "the mode of an existing directory is never changed")
		})
	}
}

func TestOS_RefusesWhatItCannotOwn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare func(t *testing.T, root string) string
		name    string
	}{
		{
			name: "the directory is a symlink",
			prepare: func(t *testing.T, root string) string {
				t.Helper()

				target := filepath.Join(root, "elsewhere")
				require.NoError(t, os.Mkdir(target, 0o700))
				require.NoError(t, os.Symlink(target, filepath.Join(root, "state")))

				return filepath.Join(root, "state")
			},
		},
		{
			name: "the path is a file",
			prepare: func(t *testing.T, root string) string {
				t.Helper()

				name := filepath.Join(root, "state")
				require.NoError(t, os.WriteFile(name, []byte("x"), 0o600))

				return name
			},
		},
		{
			name: "objects is a symlink out of the directory",
			prepare: func(t *testing.T, root string) string {
				t.Helper()

				target := filepath.Join(root, "elsewhere")
				dir := filepath.Join(root, "state")

				require.NoError(t, os.Mkdir(target, 0o700))
				require.NoError(t, os.Mkdir(dir, 0o700))
				require.NoError(t, os.Symlink(target, filepath.Join(dir, "objects")))

				return dir
			},
		},
		{
			name: "the snapshot copy is a symlink",
			prepare: func(t *testing.T, root string) string {
				t.Helper()

				dir := filepath.Join(root, "state")
				require.NoError(t, os.Mkdir(dir, 0o700))
				require.NoError(t, os.Symlink(filepath.Join(root, "target"), filepath.Join(dir, snapshotName)))

				return dir
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			dir := tt.prepare(t, root)

			_, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
			require.ErrorIs(t, err, statedir.ErrUnsafe)

			// nothing was written through the link
			entries, readErr := os.ReadDir(filepath.Join(root, "elsewhere"))
			if readErr == nil {
				assert.Empty(t, entries)
			}
		})
	}
}

func TestOS_SecondProcessIsRefused(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "state")

	first, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
	require.NoError(t, err)

	_, err = statedir.New(t.Context(), statedir.Config{Dir: dir})
	require.ErrorIs(t, err, statedir.ErrLocked)

	require.NoError(t, first.Close())

	second, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
	require.NoError(t, err, "the lock is released with the directory")
	require.NoError(t, second.Close())
}

// TestOS_ALiveWriterNoticesANameThatChangedType: on a store that stays open (no restart), an object file that was
// replaced by a directory or a symbolic link is not trusted. An empty directory and a symbolic link are replaced by
// the file again (a rename replaces the link itself, never what it points to); a directory with content is never
// removed and the object is left out of the save.
func TestOS_ALiveWriterNoticesANameThatChangedType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		replace     func(t *testing.T, name, outside string)
		wantVictim  victimCheck
		name        string
		wantOutside string
		wantOnDisk  []string
		wantPartial bool
	}{
		{
			name: "an empty directory", wantOnDisk: []string{contentAlpha, contentBeta}, wantOutside: outsideContent,
			wantVictim: fileVictim(contentBeta),
			replace: func(t *testing.T, name, _ string) {
				t.Helper()
				require.NoError(t, os.Mkdir(name, 0o700))
			},
		},
		{
			name: "a directory with content", wantOnDisk: []string{contentAlpha}, wantPartial: true,
			wantOutside: outsideContent, wantVictim: untouchedVictim,
			replace: func(t *testing.T, name, _ string) {
				t.Helper()
				require.NoError(t, os.Mkdir(name, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(name, keepName), []byte("mine"), 0o600))
			},
		},
		{
			name:        "a symbolic link to a file outside",
			wantOnDisk:  []string{contentAlpha, contentBeta},
			wantOutside: outsideContent,
			wantVictim:  fileVictim(contentBeta),
			replace: func(t *testing.T, name, outside string) {
				t.Helper()
				require.NoError(t, os.Symlink(outside, name))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			dir := filepath.Join(root, "state")
			outside := filepath.Join(root, "outside.txt")
			require.NoError(t, os.WriteFile(outside, []byte(outsideContent), 0o600))

			run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentBeta))

			victim := filepath.Join(dir, "objects", sumOf(contentBeta))
			require.NoError(t, os.Remove(victim))
			tt.replace(t, victim, outside)

			before := treeImage(t, victim)

			// the same store, the same objects, a new snapshot: nothing is reopened
			run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))

			status := run.store.Hooks().StateStatus()
			assert.Empty(t, status.LastSaveError)
			assert.Equal(t, tt.wantPartial, status.LastSavePartial)

			assert.ElementsMatch(t, tt.wantOnDisk, objectsOnDisk(t, dir, contentAlpha, contentBeta))

			untouched, err := os.ReadFile(outside)
			require.NoError(t, err)
			assert.Equal(t, tt.wantOutside, string(untouched), "what a link points to is never written")

			tt.wantVictim(t, victim, before)
		})
	}
}

func modeOf(tb testing.TB, name string) fs.FileMode {
	tb.Helper()

	info, err := os.Lstat(name)
	require.NoError(tb, err)

	return info.Mode()
}

// TestOS_AnyWriteThatDoesNotCompleteOpensTheDirectoryAgainByPath: a write that was rejected (the directory is not ours
// any more) leaves the store ready to open the path again. If the rejected directory is moved aside and another one
// is made at the path, the next save writes to the replacement; if it stays, every later write stays rejected. The
// rejected directory is byte-identical in both cases.
func TestOS_AnyWriteThatDoesNotCompleteOpensTheDirectoryAgainByPath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// arrange runs after the rejection and returns the path of the rejected directory
		arrange           func(t *testing.T, dir string) string
		name              string
		wantLastSaveError string
		wantNewErr        error
		wantRestored      wantRestored
		saves             int
		wantSaveErrors    uint64
	}{
		{
			name: "the rejected directory is moved aside and replaced",
			arrange: func(t *testing.T, dir string) string {
				t.Helper()
				require.NoError(t, os.Rename(dir, dir+".bad"))
				require.NoError(t, os.Mkdir(dir, 0o700))

				return dir + ".bad"
			},
			saves: 1, wantLastSaveError: "", wantSaveErrors: 1,
			wantRestored: wantRestored{
				etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha, contentBeta},
			},
		},
		{
			name:              "the rejected directory stays and stays rejected",
			arrange:           func(*testing.T, string) string { return "" },
			saves:             3,
			wantLastSaveError: statedir.ReasonUnsafe,
			wantSaveErrors:    4,
			wantNewErr:        statedir.ErrForeignVersion,
			wantRestored:      nothingRestored(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "state")
			run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

			// somebody else's layout now
			require.NoError(
				t,
				os.WriteFile(filepath.Join(dir, versionName), []byte("semaphore-snapshot-state 2\n"), 0o600),
			)

			run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
			require.Equal(t, statedir.ReasonUnsafe, run.store.Hooks().StateStatus().LastSaveError)

			rejected := tt.arrange(t, dir)
			if rejected == "" {
				rejected = dir
			}

			before := treeImage(t, rejected)

			for range tt.saves {
				run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
			}

			status := run.store.Hooks().StateStatus()
			assert.Equal(t, tt.wantLastSaveError, status.LastSaveError)
			assert.Equal(t, tt.wantSaveErrors, status.SaveErrors)
			assert.Equal(t, before, treeImage(t, rejected), "the rejected directory is byte-identical")
			run.close()

			store, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
			require.ErrorIs(t, err, tt.wantNewErr)

			got := nothingRestored()

			if store != nil {
				restored, restoreErr := store.Hooks().Restore(t.Context())
				require.NoError(t, restoreErr)

				got = summaryOf(restored)

				require.NoError(t, store.Close())
			}

			assert.Equal(t, tt.wantRestored, got)
		})
	}
}

// TestOS_AParentThatCannotBeReadDoesNotDisableThePersistence: the cache directory is a cache. A parent with write and
// search permission but no read permission lets the relay create the directory but not flush the parent: the
// directory is used, and the status says that the flush was skipped. (A process that runs as root can open every
// directory, so the case cannot be made there.)
func TestOS_AParentThatCannotBeReadDoesNotDisableThePersistence(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root can open a directory without read permission")
	}

	parent := filepath.Join(t.TempDir(), "cache")
	require.NoError(t, os.Mkdir(parent, 0o700))
	require.NoError(t, os.Chmod(parent, 0o300))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })

	dir := filepath.Join(parent, "state")

	store, hooks, reason := statedir.OpenOrDisable(t.Context(), statedir.Config{Dir: dir})
	require.Empty(t, reason)
	require.NotNil(t, store)

	assert.Equal(t, cachestate.ParentSyncSkipped, hooks.StateStatus().ParentSync)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		store.Run(ctx)
		close(done)
	}()

	hooks.Save(persistOf(etagOne, snapshotOne, contentAlpha))
	require.NoError(t, store.Flush(ctx))

	assert.Empty(t, hooks.StateStatus().LastSaveError)
	assert.Equal(t, uint64(1), hooks.StateStatus().Saves)

	cancel()

	select {
	case <-done:
	case <-time.After(wait):
		require.FailNow(t, "the writer did not stop")
	}

	require.NoError(t, store.Close())

	again, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
	require.NoError(t, err)

	defer func() { require.NoError(t, again.Close()) }()

	restored, err := again.Hooks().Restore(t.Context())
	require.NoError(t, err)
	assertRestored(t, wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}}, restored)
}

// TestOS_OwnershipIsCheckedAfterAForcedReopen: a write fails (the objects directory cannot be written), so the next
// write opens the directory again. Meanwhile the VERSION became foreign. The reopened directory is validated
// before the destinations are probed: an empty directory under an object name, which an allowed write would
// remove, is still there, and the full tree is the same before and after. (Skipped as root: root can write to a
// directory without permission.)
func TestOS_OwnershipIsCheckedAfterAForcedReopen(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root can write to a directory without write permission")
	}

	dir := filepath.Join(t.TempDir(), "state")
	run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

	objects := filepath.Join(dir, "objects")
	require.NoError(t, os.Chmod(objects, 0o500))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = os.Chmod(objects, 0o700) })

	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
	require.Equal(t, uint64(1), run.store.Hooks().StateStatus().SaveErrors, "the write fails")

	require.NoError(t, os.Chmod(objects, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, versionName), []byte("semaphore-snapshot-state 2\n"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(objects, sumOf(contentBeta)), 0o700))

	before := treeImage(t, dir)

	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))

	assert.Equal(t, statedir.ReasonUnsafe, run.store.Hooks().StateStatus().LastSaveError)
	assert.Equal(t, before, treeImage(t, dir))
}

func refusalCauses() []refusalCause {
	return []refusalCause{
		{
			name: "foreign files and no VERSION", wantErr: statedir.ErrUnsafe, wantReason: statedir.DisabledUnsafe,
			prepare: func(t *testing.T, path string) []string {
				t.Helper()
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, "notes.txt"), []byte("keep me"), 0o600))

				return []string{path}
			},
		},
		{
			name: "a foreign .tmp-abc alone", wantErr: statedir.ErrUnsafe, wantReason: statedir.DisabledUnsafe,
			prepare: func(t *testing.T, path string) []string {
				t.Helper()
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, foreignTmp), []byte("another tool"), 0o600))

				return []string{path}
			},
		},
		{
			name: "a foreign VERSION", wantErr: statedir.ErrForeignVersion, wantReason: statedir.DisabledForeignVersion,
			prepare: func(t *testing.T, path string) []string {
				t.Helper()
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(
					t,
					os.WriteFile(filepath.Join(path, versionName), []byte("semaphore-snapshot-state 2\n"), 0o600),
				)
				require.NoError(t, os.WriteFile(filepath.Join(path, snapshotName), []byte("future"), 0o600))

				return []string{path}
			},
		},
		{
			name: "VERSION is a directory", wantErr: statedir.ErrUnsafe, wantReason: statedir.DisabledUnsafe,
			prepare: func(t *testing.T, path string) []string {
				t.Helper()
				require.NoError(t, os.MkdirAll(filepath.Join(path, versionName), 0o700))

				return []string{path}
			},
		},
		{
			name: "world-writable", wantErr: statedir.ErrUnsafe, wantReason: statedir.DisabledUnsafe,
			prepare: func(t *testing.T, path string) []string {
				t.Helper()
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, "notes.txt"), []byte("keep me"), 0o600))
				require.NoError(t, os.Chmod(path, 0o777))

				return []string{path}
			},
		},
		{
			name: "a symbolic link", wantErr: statedir.ErrUnsafe, wantReason: statedir.DisabledUnsafe,
			prepare: func(t *testing.T, path string) []string {
				t.Helper()

				target := path + ".target"
				require.NoError(t, os.Mkdir(target, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(target, "notes.txt"), []byte("keep me"), 0o600))
				require.NoError(t, os.Symlink(target, path))

				return []string{path, target}
			},
		},
	}
}

func imagesOf(tb testing.TB, paths []string) map[string]string {
	tb.Helper()

	out := map[string]string{}

	for _, path := range paths {
		maps.Copy(out, treeImage(tb, path))
	}

	return out
}

func refusalModes() []refusalMode {
	return []refusalMode{
		{name: "New", attempt: func(t *testing.T, path string, cause refusalCause) refusal {
			t.Helper()

			watch := cause.prepare(t, path)
			before := imagesOf(t, watch)
			store, err := statedir.New(t.Context(), statedir.Config{Dir: path})

			if store != nil {
				require.NoError(t, store.Close())
			}

			return refusal{err: err, before: before, after: imagesOf(t, watch)}
		}},
		{name: "OpenOrDisable", attempt: func(t *testing.T, path string, cause refusalCause) refusal {
			t.Helper()

			watch := cause.prepare(t, path)
			before := imagesOf(t, watch)
			store, _, reason := statedir.OpenOrDisable(t.Context(), statedir.Config{Dir: path})

			if store != nil {
				require.NoError(t, store.Close())
			}

			assert.Equal(t, cause.wantReason, reason)

			return refusal{err: cause.wantErr, before: before, after: imagesOf(t, watch)}
		}},
		{name: "a live store reopens", attempt: func(t *testing.T, path string, cause refusalCause) refusal {
			t.Helper()

			// a valid store whose first save is rejected, so that the next write opens the path again
			run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: path})
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))
			require.NoError(
				t,
				os.WriteFile(filepath.Join(path, versionName), []byte("semaphore-snapshot-state 2\n"), 0o600),
			)
			run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha))
			require.Equal(t, statedir.ReasonUnsafe, run.store.Hooks().StateStatus().LastSaveError)

			// the path is now the cause, which has no lock file
			require.NoError(t, os.Rename(path, path+".old"))

			watch := cause.prepare(t, path)
			before := imagesOf(t, watch)

			run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha))

			assert.Equal(t, statedir.ReasonUnsafe, run.store.Hooks().StateStatus().LastSaveError)

			return refusal{err: cause.wantErr, before: before, after: imagesOf(t, watch)}
		}},
	}
}

// TestOS_ARefusedDirectoryIsLeftExactlyAsItWasFound: a directory that is not ours is refused by New, by OpenOrDisable
// and by the reopen of a live store, and in every case the whole tree of the refused directory is the same before
// and after: the lock file that the open creates is removed again, and nothing else is touched.
func TestOS_ARefusedDirectoryIsLeftExactlyAsItWasFound(t *testing.T) {
	t.Parallel()

	for _, cause := range refusalCauses() {
		for _, mode := range refusalModes() {
			t.Run(cause.name+"/"+mode.name, func(t *testing.T) {
				t.Parallel()

				got := mode.attempt(t, filepath.Join(t.TempDir(), "state"), cause)

				require.ErrorIs(t, got.err, cause.wantErr)
				assert.Equal(t, got.before, got.after, "the refused directory is byte-identical")
			})
		}
	}
}

// TestOSRoot_ARefusedOpenerNeverLeavesAnotherOneLockingAnUnlinkedFile: the first opener takes the lock, finds the
// directory changed between its two inspections, is refused, and removes the lock file while still holding the lock.
// A second opener had the same lock file open before it was removed, and gets the lock after the first one released
// it. That lock is on a file that is no longer at the path: the second opener notices (the file it locked is not the
// file at the path) and takes the one that is there, and the lock operation itself tells whether its attempt made
// that file. The order is made by the hooks of the roots, not by timing.
func TestOSRoot_ARefusedOpenerNeverLeavesAnotherOneLockingAnUnlinkedFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantSecondErr  error
		name           string
		wantNames      []string
		foreignStays   bool
		recreateLock   bool
		wantLockAtPath bool
	}{
		{
			name:           "the foreign file goes away: the second opener gets the directory on the file at the path",
			wantNames:      []string{lockName},
			wantLockAtPath: true,
		},
		{
			name:          "the foreign file stays: the lock file the retry made is removed, the foreign file is untouched",
			foreignStays:  true,
			wantSecondErr: statedir.ErrUnsafe,
			wantNames:     []string{"notes.txt"},
		},
		{
			name: "a lock file was there for the retry: it stays", foreignStays: true, recreateLock: true,
			wantSecondErr: statedir.ErrUnsafe, wantNames: []string{lockName, "notes.txt"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runLockRace(t, tt.foreignStays, tt.recreateLock, tt.wantSecondErr, tt.wantNames, tt.wantLockAtPath)
		})
	}
}

func runLockRace(
	t *testing.T, foreignStays, recreateLock bool, wantSecondErr error, wantNames []string, wantLockAtPath bool,
) {
	t.Helper()

	const bound = 10 * time.Second

	dir := filepath.Join(t.TempDir(), "state")
	require.NoError(t, os.Mkdir(dir, 0o700))

	var (
		firstLocked   = make(chan struct{})
		secondOpened  = make(chan struct{})
		firstReleased = make(chan struct{})
		foreign       = filepath.Join(dir, "notes.txt")
		hookErrs      = make(chan error, 8) // the hooks run on other goroutines: their errors are checked at the end
	)

	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()

	await := func(ch <-chan struct{}) {
		select {
		case <-ch:
		case <-ctx.Done():
			hookErrs <- errStepMissing
		}
	}

	first := &hookedFS{inner: statedir.NewOSFS()}
	first.afterLock = func() {
		close(firstLocked)
		await(secondOpened)
		// the directory changes between the two inspections of the first opener: it is refused
		hookErrs <- os.WriteFile(foreign, []byte("x"), 0o600)
	}
	first.afterRelease = func() {
		if !foreignStays {
			hookErrs <- os.Remove(foreign)
		}

		if recreateLock {
			hookErrs <- os.WriteFile(filepath.Join(dir, lockName), nil, 0o600)
		}

		close(firstReleased)
	}

	second := statedir.NewOSFS()

	var opened bool

	second.LockFile = func(file *os.File) error {
		if !opened {
			opened = true

			// the second opener has the lock file open, and waits until the first one released it
			close(secondOpened)
			await(firstReleased)
		}

		return statedir.LockFileExclusive(file)
	}

	type result struct {
		store *statedir.Store
		err   error
	}

	firstDone := make(chan result, 1)
	secondDone := make(chan result, 1)

	go func() {
		store, err := statedir.New(t.Context(), statedir.Config{FS: first, Dir: dir})
		firstDone <- result{store, err}
	}()

	await(firstLocked)

	go func() {
		store, err := statedir.New(t.Context(), statedir.Config{FS: second, Dir: dir})
		secondDone <- result{store, err}
	}()

	got := [2]result{receive(ctx, t, firstDone), receive(ctx, t, secondDone)}

	close(hookErrs)

	for err := range hookErrs {
		require.NoError(t, err)
	}

	slices.Sort(wantNames)
	require.ErrorIs(t, got[0].err, statedir.ErrUnsafe, "the first opener was refused")

	if wantSecondErr != nil {
		require.ErrorIs(t, got[1].err, wantSecondErr)
	} else {
		require.NoError(t, got[1].err)
	}

	if got[1].store != nil {
		defer func() { require.NoError(t, got[1].store.Close()) }()
	}

	assert.Equal(t, wantNames, sortedNames(t, dir), "what is left in the directory")

	if foreignStays {
		content, err := os.ReadFile(foreign)
		require.NoError(t, err)
		assert.Equal(t, "x", string(content), "the foreign file is byte-identical")
	}

	if wantLockAtPath {
		assertLockAtPath(t, dir)
	}
}

func sortedNames(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}

	slices.Sort(names)

	return names
}

// assertLockAtPath: the lock of the second opener is on the file at the path. When it was on a file that is no
// longer there, a third opener would lock the new file and get the directory too.
func assertLockAtPath(t *testing.T, dir string) {
	t.Helper()

	third, err := statedir.New(t.Context(), statedir.Config{FS: statedir.NewOSFS(), Dir: dir})

	require.ErrorIs(t, err, statedir.ErrLocked, "a third opener is refused while the second holds the directory")
	assert.Nil(t, third)
}

// receive returns what an opener sent, failing the test when it does not come before ctx ends.
//
//nolint:ireturn // the type parameter
func receive[T any](ctx context.Context, t *testing.T, ch <-chan T) T {
	t.Helper()

	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		require.FailNow(t, "an opener did not return")
	}

	var zero T

	return zero
}

func (h *hookedFS) Open(dir string) (statedir.Root, error) { //nolint:ireturn // implements the FS seam
	root, err := h.inner.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}

	return &hookedRoot{Root: root, fs: h}, nil
}

func (r *hookedRoot) Lock() (func() error, bool, error) {
	release, created, err := r.Root.Lock()
	if err != nil {
		return nil, false, fmt.Errorf("lock: %w", err)
	}

	r.locked.Do(func() {
		if r.fs.afterLock != nil {
			r.fs.afterLock()
		}
	})

	return func() error {
		releaseErr := release()

		r.released.Do(func() {
			if r.fs.afterRelease != nil {
				r.fs.afterRelease()
			}
		})

		return releaseErr
	}, created, nil
}
