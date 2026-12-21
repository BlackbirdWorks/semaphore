package statedir_test

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

var errSpy = errors.New("sync failed")

var errBusy = errors.New("flush busy")

var errNoFlush = errors.New("cannot flush a directory on this system")

// victimCheck says what must be under a name after a save: the tree under it as it was before the save, or a file.
type victimCheck func(t *testing.T, victim string, before map[string]string)

// TestOSFS_OpenFlushesTheParentOfEachDirectoryItCreates: a cache directory that Open creates is reachable after a
// power loss only when the entry of every created directory is durable, so the parent of each is flushed, top down;
// an existing directory costs no flush.
func TestOSFS_OpenFlushesTheParentOfEachDirectoryItCreates(t *testing.T) {
	t.Parallel()

	base := t.TempDir()

	tests := []struct {
		syncErr    error
		wantErr    error
		name       string
		dir        string
		wantSynced []string
	}{
		{name: "three new directories", dir: filepath.Join(base, "a", "b", "c"), wantSynced: []string{
			base, filepath.Join(base, "a"), filepath.Join(base, "a", "b"),
		}},
		{name: "one new directory", dir: filepath.Join(base, "one"), wantSynced: []string{base}},
		{name: "an existing directory", dir: base},
		{
			name:       "a flush that fails",
			dir:        filepath.Join(base, "fails"),
			syncErr:    errSpy,
			wantErr:    errSpy,
			wantSynced: []string{base},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var synced []string

			opener := statedir.OSFS{SyncDir: func(path string) error {
				synced = append(synced, path)

				return tt.syncErr
			}}

			root, err := opener.Open(tt.dir)

			assert.Equal(t, tt.wantSynced, synced)

			require.ErrorIs(t, err, tt.wantErr)

			if root != nil {
				require.NoError(t, root.Close())
			}

			info, statErr := os.Stat(tt.dir)
			require.NoError(t, statErr)
			assert.True(t, info.IsDir())
		})
	}
}

// TestOSFS_AFailedFlushIsRememberedAndRetriedByTheNextOpen: the path exists after a failed flush, and that does not
// mean its entry is durable. The next Open flushes what is left (not what was done) until it works, and then no more.
func TestOSFS_AFailedFlushIsRememberedAndRetriedByTheNextOpen(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	dir := filepath.Join(base, "a", "state")

	var (
		synced []string
		fail   = map[string]error{filepath.Join(base, "a"): errBusy}
	)

	opener := statedir.NewOSFS()
	opener.SyncDir = func(path string) error {
		synced = append(synced, path)

		return fail[path]
	}

	// the first open creates the path, flushes base, and fails on base/a
	_, err := opener.Open(dir)
	require.ErrorIs(t, err, statedir.ErrParentSync)
	require.ErrorIs(t, err, errBusy)
	assert.Equal(t, []string{base, filepath.Join(base, "a")}, synced)

	// the path exists now; the next open flushes only what was left, and fails again the same way
	synced = nil
	_, err = opener.Open(dir)
	require.ErrorIs(t, err, statedir.ErrParentSync)
	assert.Equal(t, []string{filepath.Join(base, "a")}, synced)

	// the flush works: the open succeeds, and the one after it has nothing left to flush
	synced, fail = nil, nil

	root, err := opener.Open(dir)
	require.NoError(t, err)
	require.NoError(t, root.Close())
	assert.Equal(t, []string{filepath.Join(base, "a")}, synced)

	synced = nil
	root, err = opener.Open(dir)
	require.NoError(t, err)
	require.NoError(t, root.Close())
	assert.Empty(t, synced)
}

// TestOSFS_APermissionErrorOnTheFlushSkipsIt: a parent that cannot be opened for the flush does not stop the open;
// the root reports the skip, and the other parents are still flushed.
func TestOSFS_APermissionErrorOnTheFlushSkipsIt(t *testing.T) {
	t.Parallel()

	base := t.TempDir()
	dir := filepath.Join(base, "a", "state")

	var synced []string

	opener := statedir.NewOSFS()
	opener.SyncDir = func(path string) error {
		synced = append(synced, path)

		if path == base {
			return fs.ErrPermission
		}

		return nil
	}

	root, err := opener.Open(dir)
	require.NoError(t, err)

	defer func() { require.NoError(t, root.Close()) }()

	assert.Equal(t, []string{base, filepath.Join(base, "a")}, synced)

	assert.Equal(t, "skipped", root.ParentSync())
}

// TestNew_RetriesAFailedParentFlushWithItsOwnOpener: the memory of a failed flush is the opener's, so New retries once
// with the opener it was given, which costs nothing. A flush that fails twice fails New.
func TestNew_RetriesAFailedParentFlushWithItsOwnOpener(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		name       string
		failures   int
		wantSynced int
	}{
		{name: "the flush works the second time", failures: 1, wantSynced: 2},
		{name: "the flush fails twice", failures: 2, wantErr: statedir.ErrParentSync, wantSynced: 2},
		{name: "the flush works", failures: 0, wantSynced: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				synced  int
				opener  = statedir.NewOSFS()
				dirPath = filepath.Join(t.TempDir(), "state")
			)

			opener.SyncDir = func(string) error {
				synced++
				if synced <= tt.failures {
					return errBusy
				}

				return nil
			}

			store, err := statedir.New(t.Context(), statedir.Config{FS: opener, Dir: dirPath})

			assert.Equal(t, tt.wantSynced, synced)

			require.ErrorIs(t, err, tt.wantErr)

			if store != nil {
				require.NoError(t, store.Close())
			}
		})
	}
}

// TestOSRoot_TheLayoutStepFollowsTheDirectoryFlushOfThePlatform: the layout step flushes the directory through the
// one function of the platform (flushDir). When the platform cannot flush a directory and says so with an error, the
// save fails and the status says io; with the function that does nothing, which is what Windows has, the same save
// succeeds. The caller is the same on every platform.
func TestOSRoot_TheLayoutStepFollowsTheDirectoryFlushOfThePlatform(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		flush      func(*os.File) error
		wantReason string
	}{
		{
			name:       "a platform that cannot flush a directory and says so",
			flush:      func(*os.File) error { return errNoFlush },
			wantReason: statedir.ReasonIO,
		},
		{name: "a platform where the flush does nothing", flush: func(*os.File) error { return nil }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opener := statedir.NewOSFS()
			opener.FlushDir = tt.flush
			opener.SyncDir = func(string) error { return nil }

			run := openStore(t, opener, statedir.Config{Dir: filepath.Join(t.TempDir(), "state")})
			run.saveAndFlush(persistOf(etagOne, snapshotOne))

			assert.Equal(t, tt.wantReason, run.store.Hooks().StateStatus().LastSaveError)
		})
	}
}

// TestNew_AParentFlushThatWasSkippedStaysSkippedAcrossARetry: the fact that an outer parent could not be flushed for
// lack of permission is kept with the pending flushes, so a store that opens after a retry still reports it (and
// logs the warning once); a retry with no skip reports none.
func TestNew_AParentFlushThatWasSkippedStaysSkippedAcrossARetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantSync    string
		outer       []error
		inner       []error
		wantWarning int
	}{
		{
			name: "skipped, then an I/O error, then it works", outer: []error{fs.ErrPermission},
			inner: []error{errBusy, nil}, wantSync: "skipped", wantWarning: 1,
		},
		{
			name: "not skipped, an I/O error, then it works", outer: []error{nil},
			inner: []error{errBusy, nil}, wantSync: "",
		},
		{
			name: "skipped and nothing else", outer: []error{fs.ErrPermission}, inner: []error{nil},
			wantSync: "skipped", wantWarning: 1,
		},
		{name: "nothing wrong", outer: []error{nil}, inner: []error{nil}, wantSync: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := t.TempDir()
			dir := filepath.Join(base, "a", "state")
			answers := map[string][]error{base: tt.outer, filepath.Join(base, "a"): tt.inner}

			opener := statedir.NewOSFS()
			opener.SyncDir = func(path string) error {
				list := answers[path]
				if len(list) == 0 {
					return nil
				}

				answers[path] = list[1:]

				return list[0]
			}

			var logs strings.Builder

			store, err := statedir.New(
				logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil))),
				statedir.Config{FS: opener, Dir: dir},
			)
			require.NoError(t, err, "New retries the flush once with its opener")

			defer func() { require.NoError(t, store.Close()) }()

			assert.Equal(t, tt.wantSync, store.Hooks().StateStatus().ParentSync)
			assert.Equal(t, tt.wantWarning, strings.Count(logs.String(), "level=WARN"))
		})
	}
}

func TestOS_TornFilesAreIgnored(t *testing.T) {
	t.Parallel()

	tests := []struct {
		damage      func(t *testing.T, dir string)
		name        string
		wantRestore string
	}{
		{
			name: "snapshot copy cut in half", wantRestore: cachestate.RestoreEmpty,
			damage: func(t *testing.T, dir string) {
				t.Helper()

				name := filepath.Join(dir, snapshotName)
				info, err := os.Stat(name)
				require.NoError(t, err)
				require.NoError(t, os.Truncate(name, info.Size()/2))
			},
		},
		{
			name: "object cut in half", wantRestore: cachestate.RestorePartial,
			damage: func(t *testing.T, dir string) {
				t.Helper()

				require.NoError(t, os.Truncate(filepath.Join(dir, "objects", sumOf("alpha-content")), 3))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "state")
			run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
			run.saveAndFlush(persistOf(etagOne, snapshotOne, "alpha-content"))
			run.close()

			tt.damage(t, dir)

			store, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
			require.NoError(t, err)

			defer func() { require.NoError(t, store.Close()) }()

			//nolint:errcheck // test exercises state transition or checks returned value directly
			_, _ = store.Hooks().Restore(t.Context())
			assert.Equal(t, tt.wantRestore, store.Hooks().StateStatus().Restore)
		})
	}
}

// TestOS_ADirectoryWhereAFileBelongsDoesNotBlockTheSaves: a directory under the name of an object or of the snapshot
// copy cannot be replaced by a rename. An empty one is removed and replaced; one with content is never removed, the
// object is left out of the save (a partial save) and the snapshot copy is reported as unsafe.
func TestOS_ADirectoryWhereAFileBelongsDoesNotBlockTheSaves(t *testing.T) {
	t.Parallel()

	objectOf := func(dir string) string { return filepath.Join(dir, "objects", sumOf(contentBeta)) }
	snapshotOf := func(dir string) string { return filepath.Join(dir, snapshotName) }

	nothing := func(*testing.T, string) {}
	content := func(t *testing.T, victim string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(victim, keepName), []byte("mine"), 0o600))
	}

	tests := []struct {
		victim         func(dir string) string
		fill           func(t *testing.T, victim string)
		wantRestoreErr error
		name           string
		wantSaveError  string
		wantVictim     victimCheck
		wantRestored   wantRestored
		wantPartial    bool
	}{
		{
			name:       "an empty directory at an object",
			victim:     objectOf,
			fill:       nothing,
			wantVictim: fileVictim(contentBeta),
			wantRestored: wantRestored{
				etag:     etagOne,
				snapshot: snapshotOne,
				objects:  []string{contentAlpha, contentBeta},
			},
		},
		{
			name: "a directory with content at an object", victim: objectOf, fill: content,
			wantVictim: untouchedVictim, wantPartial: true,
			wantRestored: wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}},
		},
		{
			name:       "an empty directory at the snapshot copy",
			victim:     snapshotOf,
			fill:       nothing,
			wantVictim: regularFileVictim,
			wantRestored: wantRestored{
				etag:     etagOne,
				snapshot: snapshotOne,
				objects:  []string{contentAlpha, contentBeta},
			},
		},
		{
			name: "a directory with content at the snapshot copy", victim: snapshotOf, fill: content,
			wantVictim: untouchedVictim, wantSaveError: statedir.ReasonUnsafe,
			wantRestoreErr: cachestate.ErrNothingRestored,
			wantRestored:   nothingRestored(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "state")
			persist := persistOf(etagOne, snapshotOne, contentAlpha, contentBeta)

			first := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
			first.saveAndFlush(persist)
			first.close()

			victim := tt.victim(dir)

			require.NoError(t, os.Remove(victim))
			require.NoError(t, os.Mkdir(victim, 0o700))
			tt.fill(t, victim)

			before := treeImage(t, victim)

			second := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})

			//nolint:errcheck // test exercises state transition or checks returned value directly
			_, _ = second.store.Hooks().Restore(t.Context())
			second.saveAndFlush(persist)

			status := second.store.Hooks().StateStatus()
			assert.Equal(t, tt.wantSaveError, status.LastSaveError)
			assert.Equal(t, tt.wantPartial, status.LastSavePartial)
			second.close()

			tt.wantVictim(t, victim, before)

			third, err := statedir.New(t.Context(), statedir.Config{Dir: dir})
			require.NoError(t, err)

			defer func() { require.NoError(t, third.Close()) }()

			restored, err := third.Hooks().Restore(t.Context())
			assertRestore(t, tt.wantRestored, tt.wantRestoreErr, restored, err)
		})
	}
}

// untouchedVictim: what was there is byte-identical: the same names, types, modes, contents and link targets.
func untouchedVictim(t *testing.T, victim string, before map[string]string) {
	t.Helper()

	assert.Equal(t, before, treeImage(t, victim), "a directory with content is never changed or removed")
}

// fileVictim: the name is a regular file with this content (the object written in place of the directory or link).
func fileVictim(content string) victimCheck {
	return func(t *testing.T, victim string, _ map[string]string) {
		t.Helper()

		assert.Equal(t, map[string]string{victim: modeNote(0o600) + content}, treeImage(t, victim))
	}
}

// regularFileVictim: the name is a regular file that is not empty (the snapshot copy written in place).
func regularFileVictim(t *testing.T, victim string, _ map[string]string) {
	t.Helper()

	info, err := os.Lstat(victim)
	require.NoError(t, err)
	assert.True(t, info.Mode().IsRegular())
	assert.Positive(t, info.Size())
}
