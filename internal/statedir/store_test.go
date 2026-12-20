package statedir_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

var errNotAvailable = errors.New("the directory is not available")

type failingFS struct{ err error }

// logBuffer collects the log lines of a test.
type logBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func TestStore_CostIsProportionalToTheChange(t *testing.T) {
	t.Parallel()

	const count = 2000

	contents := make([]string, count)
	for i := range contents {
		contents[i] = fmt.Sprintf(`{"flag-%d":{}}`, i)
	}

	fault := &faults{}
	run := openStore(t, &memFS{disk: newMemDisk(), faults: fault}, statedirConfig())

	run.saveAndFlush(persistOf(etagOne, snapshotOne, contents...))

	// the first save writes every object once, the snapshot and the layout version
	assert.Equal(t, count+2, fault.count(opCreate))
	assert.Equal(t, count+2, fault.count("write"))

	// one object changes: one object file and the snapshot are written, nothing else
	changed := append([]string(nil), contents...)
	changed[count/2] = `{"flag-changed":{}}`

	fault.reset()
	run.saveAndFlush(persistOf(`"e2"`, "snapshot-2", changed...))

	assert.Equal(t, 2, fault.count(opCreate), "one object and the snapshot")
	assert.Equal(t, 2, fault.count("write"))
	assert.Equal(t, 2, fault.count("rename"))
	assert.Equal(t, 1, fault.count("remove objects/"+sumOf(contents[count/2])), "the old object is collected")

	// an unchanged snapshot costs no write
	fault.reset()
	run.saveAndFlush(persistOf(`"e2"`, "snapshot-2", changed...))
	assert.Zero(t, fault.count(opCreate))

	// a new ETag with the same objects rewrites the snapshot and no object
	fault.reset()
	run.saveAndFlush(persistOf(`"e3"`, "snapshot-2", changed...))
	assert.Equal(t, 1, fault.count(opCreate))
	assert.Equal(t, 1, fault.count("rename snapshot.json"))
}

func TestStore_GarbageCollection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		second     cachestate.Persist
		wantObject []string
	}{
		{
			name:       "an object that left the snapshot is removed",
			second:     persistOf(`"e2"`, "snapshot-2", contentBeta, "delta"),
			wantObject: []string{contentBeta, "delta"},
		},
		{
			name:       "stale content is kept while a name still carries it",
			second:     withStale(persistOf(`"e2"`, "snapshot-2", contentBeta), contentAlpha),
			wantObject: []string{contentAlpha, contentBeta},
		},
		{
			name:       "nothing left to keep",
			second:     persistOf(`"e2"`, "snapshot-2"),
			wantObject: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			run := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())

			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentBeta, "gamma"))

			// leftovers of a crashed process, and a file that is not ours
			disk.write(tmpLeftover, []byte("half"))
			disk.write("objects/"+tmpLeftover, []byte("half"))
			disk.write("objects/README", []byte("not ours"))

			run.saveAndFlush(tt.second)
			run.close()

			want := []string{versionName, snapshotName, "objects/README"}
			for _, content := range tt.wantObject {
				want = append(want, objectFile(content))
			}

			assert.ElementsMatch(t, want, disk.names())
		})
	}
}

func TestStore_ByteBudget(t *testing.T) {
	t.Parallel()

	const budget = 8

	tests := []struct {
		persist     cachestate.Persist
		name        string
		wantObjects []string
		wantPartial bool
		// wantPartialSaves is the number of partial saves counted
		wantPartialSaves uint64
	}{
		{
			name: "current objects that fit are all saved", persist: persistOf(etagOne, "m", contentAAAA, "bbbb"),
			wantObjects: []string{contentAAAA, "bbbb"},
		},
		{
			name:        "over the budget the current objects are kept smallest first: two names come back, not one",
			persist:     persistOf(etagOne, "m", contentAAAA, "bb", "cccccc"),
			wantObjects: []string{contentAAAA, "bb"}, wantPartial: true, wantPartialSaves: 1,
		},
		{
			name:        "over the budget the stale content is dropped first",
			persist:     withStale(persistOf(etagOne, "m", contentAAAA, "bbbb", "cccc"), "dd"),
			wantObjects: []string{contentAAAA, "bbbb"}, wantPartial: true, wantPartialSaves: 1,
		},
		{
			name:        "stale content takes what is left, and no more, and that is not a partial save",
			persist:     withStale(persistOf(etagOne, "m", contentAAAA), "bbbb", "cccc"),
			wantObjects: []string{contentAAAA, sumOrderedFirst("bbbb", "cccc")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fsys := &memFS{disk: newMemDisk(), faults: &faults{}}
			run := openStore(t, fsys, statedir.Config{MaxBytes: budget})
			run.saveAndFlush(tt.persist)

			status := run.store.Hooks().StateStatus()
			assert.Empty(t, status.LastSaveError, "a partial save is not an error")
			assert.Equal(t, tt.wantPartial, status.LastSavePartial)
			assert.Equal(t, uint64(1), status.Saves)
			assert.Zero(t, status.SaveErrors)

			assert.Equal(t, tt.wantPartialSaves, status.PartialSaves)
			run.close()

			restored, _, err := restoreOf(t, fsys)
			require.NoError(t, err)
			assertRestored(t, wantRestored{etag: etagOne, snapshot: "m", objects: tt.wantObjects}, restored)
		})
	}
}

// sumOrderedFirst is the one of the contents whose checksum sorts first: the stale object that is kept when only
// one fits.
func sumOrderedFirst(contents ...string) string {
	return slices.MinFunc(contents, func(a, b string) int { return cmp.Compare(sumOf(a), sumOf(b)) })
}

func TestStore_SaveNeverWaitsForTheDisk(t *testing.T) {
	t.Parallel()

	var (
		once    sync.Once
		blocked = make(chan struct{})
		release = make(chan struct{})
	)

	fault := &faults{gate: func(op string) {
		if op != opCreate {
			return
		}

		once.Do(func() {
			close(blocked)

			<-release
		})
	}}

	disk := newMemDisk()
	run := openStore(t, &memFS{disk: disk, faults: fault}, statedirConfig())
	hooks := run.store.Hooks()

	hooks.Save(persistOf(etagOne, snapshotOne, "one"))

	select {
	case <-blocked:
	case <-time.After(wait):
		require.FailNow(t, "the writer did not start")
	}

	// the disk is stuck: Save returns at once and the snapshots queue latest-wins
	returned := make(chan struct{})

	go func() {
		hooks.Save(persistOf(`"e2"`, "snapshot-2", "two"))
		hooks.Save(persistOf(`"e3"`, "snapshot-3", "three"))
		close(returned)
	}()

	select {
	case <-returned:
	case <-time.After(wait):
		require.FailNow(t, "Save waited for the disk")
	}

	assert.True(t, hooks.StateStatus().Pending)

	close(release)
	run.flush()

	assert.False(t, hooks.StateStatus().Pending)
	assert.Equal(
		t,
		2,
		fault.count("rename snapshot.json"),
		"the snapshot in flight and the latest, never the one between",
	)

	run.close()

	restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
	require.NoError(t, err)
	assertRestored(t, wantRestored{etag: `"e3"`, snapshot: "snapshot-3", objects: []string{"three"}}, restored)
}

func TestStore_FlushIsBoundedByItsContext(t *testing.T) {
	t.Parallel()

	// no writer is running: a queued snapshot is never written, and Flush gives up with its context
	store, err := statedir.New(
		t.Context(),
		statedir.Config{FS: &memFS{disk: newMemDisk(), faults: &faults{}}, Dir: stateDirName},
	)
	require.NoError(t, err)

	store.Hooks().Save(persistOf(etagOne, snapshotOne))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, store.Flush(ctx), context.Canceled)
	require.NoError(t, store.Close())
}

func TestStore_SavingANilSnapshotDoesNothing(t *testing.T) {
	t.Parallel()

	fault := &faults{}
	run := openStore(t, &memFS{disk: newMemDisk(), faults: fault}, statedirConfig())

	run.store.Hooks().Save(cachestate.Persist{ETag: etagOne})
	run.flush()

	assert.Zero(t, fault.steps)
	assert.Equal(t, cachestate.StateStatus{Enabled: true}, run.store.Hooks().StateStatus())
}

// TestStore_TheLockRefusesASecondOwner: the lock refuses the second owner, and the directory is free again once the
// first one closed it.
func TestStore_TheLockRefusesASecondOwner(t *testing.T) {
	t.Parallel()

	fsys := &memFS{disk: newMemDisk(), faults: &faults{}}
	first, err := statedir.New(t.Context(), statedir.Config{FS: fsys, Dir: stateDirName})
	require.NoError(t, err)

	_, err = statedir.New(t.Context(), statedir.Config{FS: fsys, Dir: stateDirName})
	require.ErrorIs(t, err, statedir.ErrLocked)

	require.NoError(t, first.Close())

	second, err := statedir.New(t.Context(), statedir.Config{FS: fsys, Dir: stateDirName})
	require.NoError(t, err)
	require.NoError(t, second.Close())
}

// TestStore_WithoutALockTheLastWriterWins: without a lock the last writer wins and nothing is corrupted.
func TestStore_WithoutALockTheLastWriterWins(t *testing.T) {
	t.Parallel()

	const rounds = 30

	disk := newMemDisk()
	fsys := &memFS{disk: disk, faults: &faults{}, noLock: true}
	left := openStore(t, fsys, statedirConfig())
	right := openStore(t, fsys, statedirConfig())

	var wg sync.WaitGroup

	for i := range rounds {
		// only the states of THIS round are acceptable: a snapshot left over from an earlier round fails
		states := map[string]wantRestored{}

		// the two writers save different states at the same time
		leftState := persistOf(
			fmt.Sprintf(`"l%d"`, i),
			fmt.Sprintf("snapshot-l%d", i),
			fmt.Sprintf("l-%d", i),
			contentShared,
		)
		rightState := persistOf(
			fmt.Sprintf(`"r%d"`, i),
			fmt.Sprintf("snapshot-r%d", i),
			fmt.Sprintf("r-%d", i),
			contentShared,
		)
		states[fmt.Sprintf(`"l%d"`, i)] = wantRestored{
			etag: fmt.Sprintf(`"l%d"`, i), snapshot: fmt.Sprintf("snapshot-l%d", i),
			objects: []string{fmt.Sprintf("l-%d", i), contentShared},
		}
		states[fmt.Sprintf(`"r%d"`, i)] = wantRestored{
			etag: fmt.Sprintf(`"r%d"`, i), snapshot: fmt.Sprintf("snapshot-r%d", i),
			objects: []string{fmt.Sprintf("r-%d", i), contentShared},
		}

		wg.Go(func() { left.saveAndFlushAsserting(leftState) })
		wg.Go(func() { right.saveAndFlushAsserting(rightState) })
		wg.Wait()

		// neither writer failed to save: the temporary names of the two never collide
		assert.Zero(
			t,
			left.store.Hooks().StateStatus().SaveErrors,
			"round %d, left: %s",
			i,
			left.store.Hooks().StateStatus().LastSaveError,
		)
		assert.Zero(
			t,
			right.store.Hooks().StateStatus().SaveErrors,
			"round %d, right: %s",
			i,
			right.store.Hooks().StateStatus().LastSaveError,
		)

		restored, status, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}, noLock: true})
		require.NoError(t, err)

		// the snapshot and its ETag belong together, whoever wrote them; every object returned verified,
		// belongs to that state, and an object that the other writer collected is simply absent
		want, known := states[restored.ETag]
		require.True(t, known, "an ETag that is not of this round: %s", restored.ETag)
		assert.Equal(t, want.snapshot, string(restored.Snapshot))

		for _, content := range restored.Objects {
			assert.Contains(t, want.objects, string(content))
		}

		assert.Equal(t, len(want.objects)-len(restored.Objects), status.DiscardedObjects)
	}
}

func TestNew_Refuses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		cfg     statedir.Config
	}{
		{name: "no directory configured", cfg: statedir.Config{}, wantErr: statedir.ErrNoDir},
		{
			name:    "the file system cannot open the directory",
			cfg:     statedir.Config{FS: failingFS{err: errNotAvailable}, Dir: stateDirName},
			wantErr: errNotAvailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := statedir.New(t.Context(), tt.cfg)

			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, store)
		})
	}
}

func (f failingFS) Open(string) (statedir.Root, error) { //nolint:ireturn // implements the FS seam
	return nil, f.err
}

func TestStore_ASkippedParentFlushIsReportedLoggedOnceAndDoesNotDisable(t *testing.T) {
	t.Parallel()

	logs := &logBuffer{}
	fsys := &memFS{disk: newMemDisk(), faults: &faults{}, parentSync: cachestate.ParentSyncSkipped}

	store, hooks, reason := statedir.OpenOrDisable(
		logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil))),
		statedir.Config{FS: fsys, Dir: "cache/state"},
	)
	require.Empty(t, reason, "persistence is not disabled")
	require.NotNil(t, store)

	defer func() { require.NoError(t, store.Close()) }()

	assert.Equal(t, cachestate.ParentSyncSkipped, hooks.StateStatus().ParentSync)

	lines := logs.lines()
	require.Len(t, lines, 1, "logged once")
	assert.Contains(t, lines[0], "level=WARN")
	assert.Contains(t, lines[0], "path=cache/state")
}

// image is every file of the disk with its content: two images are equal when nothing was added, changed or removed.
func image(disk *memDisk) map[string]string {
	out := map[string]string{}

	for _, name := range disk.names() {
		data, _ := disk.read(name)
		out[name] = string(data)
	}

	return out
}

func TestNew_NeverTouchesADirectoryThatIsNotOurs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files   map[string]string
		wantErr error
		name    string
	}{
		{
			name: "files of somebody else and no VERSION",
			files: map[string]string{
				snapshotName: "{}", ".tmp-user": "mine", notesName: "keep me", "objects/" + sumOf("x"): "x",
			},
			wantErr: statedir.ErrUnsafe,
		},
		{
			name:    "one foreign file is enough",
			files:   map[string]string{notesName: "keep me"},
			wantErr: statedir.ErrUnsafe,
		},
		{
			name: "a newer layout version, with files",
			files: map[string]string{
				versionName:  foreignLayout,
				snapshotName: "future format",
				"extra":      "x",
			},
			wantErr: statedir.ErrForeignVersion,
		},
		{
			name:    "a VERSION of another product",
			files:   map[string]string{versionName: "hello"},
			wantErr: statedir.ErrForeignVersion,
		},
		{name: "our own leftovers are fine", files: map[string]string{tmpLeftover: "half"}},
		{
			name: "a foreign .tmp-abc alone is not ours", files: map[string]string{foreignTmp: "another tool"},
			wantErr: statedir.ErrUnsafe,
		},
		{
			name:    "a legacy decimal name is foreign too",
			files:   map[string]string{".tmp-1": "x"},
			wantErr: statedir.ErrUnsafe,
		},
		{name: "an empty directory is fine"},
		{
			name:  "a directory that is ours",
			files: map[string]string{versionName: "semaphore-snapshot-state 1\n", "objects/" + sumOf("x"): "x"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			for name, content := range tt.files {
				disk.write(name, []byte(content))
			}

			before := image(disk)

			fsys := &memFS{disk: disk, faults: &faults{}}
			store, err := statedir.New(t.Context(), statedir.Config{FS: fsys, Dir: stateDirName})

			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantErr == nil, store != nil)

			if store != nil {
				require.NoError(t, store.Close())
			}

			assert.Equal(t, before, image(disk), "nothing was written, changed or removed")
			assert.Zero(t, fsys.faults.steps, "not one mutating file operation")
		})
	}
}

func TestStore_ADirectoryThatBecomesForeignIsNotTouched(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()
	run := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

	// somebody wipes our layout and puts their files there
	disk.remove(versionName)
	disk.removeObjectsDir()
	disk.write(notesName, []byte("keep me"))

	before := image(disk)

	run.saveAndFlush(persistOf(`"e2"`, "snapshot-2", contentBeta))

	status := run.store.Hooks().StateStatus()
	assert.Equal(t, statedir.ReasonUnsafe, status.LastSaveError)
	assert.Equal(t, uint64(1), status.SaveErrors)
	assert.Equal(t, before, image(disk), "nothing was written, changed or removed")
}

func TestStore_GarbageCollectionRemovesOnlyNamesItWrote(t *testing.T) {
	t.Parallel()

	// garbage collection removes only what this package wrote: a checksum name or a temporary file
	disk := newMemDisk()
	run := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

	disk.write(notesObject, []byte(keepName))
	disk.write(tmpUserObject, []byte(keepName))
	disk.write("objects/"+strings.Repeat("A", 64), []byte("keep: not lower case hex"))
	disk.write("objects/"+tmpLeftover, []byte("ours"))

	run.saveAndFlush(persistOf(`"e2"`, "snapshot-2", contentBeta))

	assert.ElementsMatch(t, []string{
		snapshotName,
		"objects/" + strings.Repeat("A", 64),
		objectFile(contentBeta),
		tmpUserObject,
		notesObject,
		versionName,
	}, disk.names())
}

func (l *logBuffer) Write(data []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.buf.Write(data)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (l *logBuffer) lines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Split(strings.TrimSpace(l.buf.String()), "\n")
}

func TestOpenOrDisable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare         func(t *testing.T) statedir.Config
		name            string
		wantReason      string
		wantLogContains []string
		wantStatus      cachestate.StateStatus
		wantStore       bool
	}{
		{
			name: "a usable directory", wantReason: "", wantStore: true,
			wantStatus: cachestate.StateStatus{Enabled: true},
			prepare: func(*testing.T) statedir.Config {
				return statedir.Config{FS: &memFS{disk: newMemDisk(), faults: &faults{}}, Dir: stateDirName}
			},
		},
		{
			name:       "files of somebody else",
			wantReason: statedir.DisabledUnsafe,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledUnsafe,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledUnsafe},
			prepare: func(*testing.T) statedir.Config {
				disk := newMemDisk()
				disk.write(notesName, []byte("x"))

				return statedir.Config{FS: &memFS{disk: disk, faults: &faults{}}, Dir: stateDirName}
			},
		},
		{
			name:       "another layout version",
			wantReason: statedir.DisabledForeignVersion,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledForeignVersion,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledForeignVersion},
			prepare: func(*testing.T) statedir.Config {
				disk := newMemDisk()
				disk.write(versionName, []byte("semaphore-snapshot-state 9\n"))

				return statedir.Config{FS: &memFS{disk: disk, faults: &faults{}}, Dir: stateDirName}
			},
		},
		{
			name:       "another process holds it",
			wantReason: statedir.DisabledLocked,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledLocked,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledLocked},
			prepare: func(t *testing.T) statedir.Config {
				t.Helper()

				fsys := &memFS{disk: newMemDisk(), faults: &faults{}}
				holder, err := statedir.New(t.Context(), statedir.Config{FS: fsys, Dir: stateDirName})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, holder.Close()) })

				return statedir.Config{FS: fsys, Dir: stateDirName}
			},
		},
		{
			name:       "the system refuses access",
			wantReason: statedir.DisabledUnsafe,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledUnsafe,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledUnsafe},
			prepare: func(*testing.T) statedir.Config {
				return statedir.Config{FS: failingFS{err: fs.ErrPermission}, Dir: stateDirName}
			},
		},
		{
			name:       "a VERSION that is too large to be one",
			wantReason: statedir.DisabledUnsafe,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledUnsafe,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledUnsafe},
			prepare: func(*testing.T) statedir.Config {
				disk := newMemDisk()
				disk.write(versionName, []byte(strings.Repeat("x", 1024)))

				return statedir.Config{FS: &memFS{disk: disk, faults: &faults{}}, Dir: stateDirName}
			},
		},
		{
			name:       "a VERSION that cannot be read",
			wantReason: statedir.DisabledError,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledError,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledError},
			prepare: func(*testing.T) statedir.Config {
				disk := newMemDisk()
				disk.write(versionName, []byte("semaphore-snapshot-state 1\n"))

				return statedir.Config{
					FS:  &memFS{disk: disk, faults: &faults{failRead: map[string]error{versionName: errNotAvailable}}},
					Dir: stateDirName,
				}
			},
		},
		{
			name:       "the parent directory cannot be flushed",
			wantReason: statedir.DisabledParentSync,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledParentSync,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledParentSync},
			prepare: func(*testing.T) statedir.Config {
				return statedir.Config{FS: failingFS{err: statedir.ErrParentSync}, Dir: stateDirName}
			},
		},
		{
			name:       "any other failure",
			wantReason: statedir.DisabledError,
			wantStatus: cachestate.StateStatus{
				Restore:        cachestate.RestoreDisabled,
				DisabledReason: statedir.DisabledError,
			},
			wantLogContains: []string{levelError, "reason=" + statedir.DisabledError},
			prepare: func(*testing.T) statedir.Config {
				return statedir.Config{FS: failingFS{err: errNotAvailable}, Dir: stateDirName}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &logBuffer{}
			cfg := tt.prepare(t)
			ctx := logctx.With(
				t.Context(),
				slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			)

			store, hooks, reason := statedir.OpenOrDisable(ctx, cfg)
			assert.Equal(t, tt.wantReason, reason)
			require.NotNil(t, hooks.StateStatus, "the hooks are always there: the relay never fails to start")

			assert.Equal(t, tt.wantStore, store != nil)
			assert.Equal(t, tt.wantStore, hooks.Save != nil)
			assert.Equal(t, tt.wantStore, hooks.Restore != nil)
			assert.Equal(t, tt.wantStatus, hooks.StateStatus())

			lines := nonEmpty(logs.lines())
			assert.Len(t, lines, min(len(tt.wantLogContains), 1), "logged once, or not at all")

			for _, want := range tt.wantLogContains {
				assert.Contains(t, strings.Join(lines, "\n"), want)
			}

			if store != nil {
				require.NoError(t, store.Close())
			}
		})
	}
}

func nonEmpty(lines []string) []string {
	var out []string

	for _, line := range lines {
		if line != "" {
			out = append(out, line)
		}
	}

	return out
}

// treeImage is every entry of a real directory: the type, the permissions (where the system has them), the content of
// each file and the target of each link: two images are equal when nothing was
// added, removed, changed or made into something else, a directory included.
func treeImage(tb testing.TB, dir string) map[string]string {
	tb.Helper()

	out := map[string]string{}

	require.NoError(tb, filepath.WalkDir(dir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		switch {
		case entry.Type()&fs.ModeSymlink != 0:
			target, linkErr := os.Readlink(name)
			out[name] = "<link " + target + ">"

			if linkErr != nil {
				return fmt.Errorf("readlink: %w", linkErr)
			}

			return nil
		case entry.IsDir():
			info, infoErr := entry.Info()
			out[name] = "<dir " + modeNote(info.Mode()) + ">"

			if infoErr != nil {
				return fmt.Errorf("info: %w", infoErr)
			}

			return nil
		}

		info, infoErr := entry.Info()
		if infoErr != nil {
			return fmt.Errorf("info: %w", infoErr)
		}

		data, readErr := os.ReadFile(name)
		out[name] = modeNote(info.Mode()) + string(data)

		if readErr != nil {
			return fmt.Errorf("read file: %w", readErr)
		}

		return nil
	}))

	return out
}

// TestStore_OwnershipIsCheckedBeforeAnythingIsTouched: on every write the VERSION file is validated before anything is
// probed, removed or written. A VERSION that became foreign (or unreadable) between two saves stops the save
// untouched: the full directory listing and every content are the same before and after, including an empty
// directory under an object name that the write would otherwise have removed.
func TestStore_OwnershipIsCheckedBeforeAnythingIsTouched(t *testing.T) {
	t.Parallel()

	tests := []struct {
		damage func(t *testing.T, dir string)
		name   string
	}{
		{
			name: "another layout version",
			damage: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(
					t,
					os.WriteFile(filepath.Join(dir, versionName), []byte(foreignLayout), 0o600),
				)
			},
		},
		{
			name: "a VERSION of another product",
			damage: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.WriteFile(filepath.Join(dir, versionName), []byte("hello"), 0o600))
			},
		},
		{
			name: "a VERSION that is a directory",
			damage: func(t *testing.T, dir string) {
				t.Helper()
				require.NoError(t, os.Remove(filepath.Join(dir, versionName)))
				require.NoError(t, os.Mkdir(filepath.Join(dir, versionName), 0o700))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "state")
			run := openStore(t, statedir.NewOSFS(), statedir.Config{Dir: dir})
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

			tt.damage(t, dir)

			// an empty directory where the next write would put an object: it is removed by a write that is
			// allowed to touch the directory
			require.NoError(t, os.Mkdir(filepath.Join(dir, "objects", sumOf(contentBeta)), 0o700))

			before := treeImage(t, dir)

			run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))

			status := run.store.Hooks().StateStatus()
			assert.Equal(t, statedir.ReasonUnsafe, status.LastSaveError)
			assert.Equal(t, uint64(1), status.SaveErrors)
			assert.Equal(t, before, treeImage(t, dir), "nothing was added, changed or removed")
		})
	}
}

func TestStore_OwnershipIsCheckedAfterAReopenToo(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()
	fault := &faults{}
	fsys := &memFS{disk: disk, faults: fault}
	run := openStore(t, fsys, statedirConfig())
	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

	// a failed write: the next write opens the directory again
	fault.reset()
	fault.failAt, fault.err = 1, syscall.EIO

	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
	require.Equal(t, uint64(1), run.store.Hooks().StateStatus().SaveErrors)

	// meanwhile the directory became somebody else's
	disk.write(versionName, []byte(foreignLayout))

	before := image(disk)
	opens := fsys.opens.Load()

	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))

	assert.Equal(t, opens+1, fsys.opens.Load(), "the directory was opened again")
	assert.Equal(t, statedir.ReasonUnsafe, run.store.Hooks().StateStatus().LastSaveError)
	assert.Equal(t, before, image(disk), "nothing was added, changed or removed")
}

// A reopen by the writer that is refused logs through the logger of the writer, with the component of the store: the
// line is written on the goroutine of Run, which carries the logger in its context.
func TestStore_AReopenThatCannotRemoveItsLockFileIsLoggedByTheWriter(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()
	fault := &faults{}
	fsys := &memFS{disk: disk, faults: fault, unlinkHeld: true}
	logs := &logBuffer{}
	run := openStore(t, fsys, statedir.Config{}, slog.New(slog.NewTextHandler(logs, nil)))
	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

	// a failed write: the next write opens the directory again
	fault.reset()
	fault.failAt, fault.err = 1, syscall.EIO

	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
	require.Equal(t, uint64(1), run.store.Hooks().StateStatus().SaveErrors)

	// the directory turns foreign under the lock of the reopen, and its lock file cannot be removed
	fsys.lockMu.Lock()
	fsys.removeLockErr = syscall.EBUSY
	fsys.afterLock = func() { disk.write(versionName, []byte(foreignLayout)) }
	fsys.lockMu.Unlock()

	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))

	assert.Equal(t, statedir.ReasonUnsafe, run.store.Hooks().StateStatus().LastSaveError)

	var refused []string

	for _, line := range nonEmpty(logs.lines()) {
		if strings.Contains(line, "reason=lock-file") {
			refused = append(refused, line)
		}
	}

	require.Len(t, refused, 1)
	assert.Contains(t, refused[0], "component=statedir")
}

// TestNew_ARefusalIsHandledInTheOrderOfTheSystem: nothing is created in a directory before it is known to be ours. A
// directory that is foreign from the start is refused by the read-only inspection: no lock, no lock file, nothing to
// remove. A directory that turns foreign between the two inspections (the second one is under the lock) is refused
// after the lock was taken, and the lock file this open created is removed in the order of the system: while it is
// still locked where that is possible (Unix), after the lock was released where it is not (Windows). A lock file
// that was there before stays. A lock file that cannot be removed is logged and never replaces the refusal.
func TestNew_ARefusalIsHandledInTheOrderOfTheSystem(t *testing.T) {
	t.Parallel()

	foreignFile := func(d *memDisk) { d.write(notesName, []byte("x")) }
	foreignVersion := func(d *memDisk) { d.write(versionName, []byte(foreignLayout)) }

	tests := []struct {
		files         map[string]string
		change        func(*memDisk)
		removeLockErr error
		wantErr       error
		name          string
		wantLog       []string
		wantOps       []string
		unlinkHeld    bool
	}{
		{
			name: "foreign from the start (Unix)", files: map[string]string{notesName: "x"}, unlinkHeld: true,
			wantErr: statedir.ErrUnsafe, wantOps: []string{opClose},
		},
		{
			name: "foreign from the start (Windows)", files: map[string]string{notesName: "x"},
			wantErr: statedir.ErrUnsafe, wantOps: []string{opClose},
		},
		{
			name: "a foreign version from the start", files: map[string]string{versionName: foreignLayout},
			wantErr: statedir.ErrForeignVersion, wantOps: []string{opClose},
		},
		{
			name: "foreign under the lock (Unix): removed while locked", change: foreignFile, unlinkHeld: true,
			wantErr: statedir.ErrUnsafe, wantOps: []string{opLock, opRemoveLock, opUnlock, opClose},
		},
		{
			name: "foreign under the lock (Windows): closed first", change: foreignFile,
			wantErr: statedir.ErrUnsafe, wantOps: []string{opLock, opUnlock, opRemoveLock, opClose},
		},
		{
			name: "a foreign version under the lock (Unix)", change: foreignVersion, unlinkHeld: true,
			wantErr: statedir.ErrForeignVersion, wantOps: []string{opLock, opRemoveLock, opUnlock, opClose},
		},
		{
			name: "a lock file that was there before stays", files: map[string]string{"LOCK": ""}, change: foreignFile,
			unlinkHeld: true, wantErr: statedir.ErrUnsafe, wantOps: []string{opLock, opUnlock, opClose},
		},
		{
			name:          "a lock file that cannot be removed (Unix)",
			change:        foreignFile,
			unlinkHeld:    true,
			removeLockErr: syscall.EBUSY,
			wantErr:       statedir.ErrUnsafe,
			wantOps: []string{
				opLock,
				opRemoveLock,
				opUnlock,
				opClose,
			},
			wantLog: []string{"level=WARN", "reason=lock-file"},
		},
		{
			name:          "a lock file that cannot be removed (Windows)",
			change:        foreignFile,
			removeLockErr: syscall.EBUSY,
			wantErr:       statedir.ErrUnsafe,
			wantOps: []string{
				opLock,
				opUnlock,
				opRemoveLock,
				opClose,
			},
			wantLog: []string{"level=WARN", "reason=lock-file"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			for name, content := range tt.files {
				disk.write(name, []byte(content))
			}

			logs := &logBuffer{}
			fsys := &memFS{disk: disk, faults: &faults{}, removeLockErr: tt.removeLockErr, unlinkHeld: tt.unlinkHeld}

			if tt.change != nil {
				fsys.afterLock = func() { tt.change(disk) }
			}

			store, err := statedir.New(
				logctx.With(t.Context(), slog.New(slog.NewTextHandler(logs, nil))),
				statedir.Config{FS: fsys, Dir: stateDirName},
			)

			require.ErrorIs(t, err, tt.wantErr, "the reason of the refusal is never masked")
			assert.Nil(t, store)
			assert.Equal(t, tt.wantOps, fsys.takeLockOps(), "the order of the lock operations")
			assert.Zero(t, fsys.faults.count("create"), "nothing was created")

			lines := nonEmpty(logs.lines())
			assert.Len(t, lines, min(len(tt.wantLog), 1))

			for _, want := range tt.wantLog {
				assert.Contains(t, strings.Join(lines, "\n"), want)
				assert.Contains(t, strings.Join(lines, "\n"), "component=statedir",
					"the line is logged with the logger of the context, which carries the component")
			}
		})
	}
}

// TestStore_ATakenTemporaryNameIsReplaced: a temporary file is created exclusively under a random name; a name that
// is taken is replaced by another, a bounded number of times.
func TestStore_ATakenTemporaryNameIsReplaced(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		wantLastSaveError string
		wantSaveErrors    uint64
		taken             int32
	}{
		{name: "no name is taken", taken: 0},
		{name: "three names are taken", taken: 3},
		{name: "every attempt but the last", taken: 7},
		{name: "every attempt is taken", taken: 8, wantLastSaveError: statedir.ReasonIO, wantSaveErrors: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fsys := &memFS{disk: newMemDisk(), faults: &faults{}}
			run := openStore(t, fsys, statedirConfig())

			fsys.existFirst.Store(tt.taken)
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

			status := run.store.Hooks().StateStatus()
			assert.Equal(t, tt.wantLastSaveError, status.LastSaveError)
			assert.Equal(t, tt.wantSaveErrors, status.SaveErrors)
		})
	}
}

// TestStore_LeftoverTemporaryFilesAreRemovedOnlyWhereTheLockIsHeld: a crashed writer leaves temporary files, named
// ".tmp-" and hex. Where the lock gives this store the directory they are stale and are removed by pattern; without
// a lock another writer may be in the middle of a write, so they are not ours and stay. Foreign names stay always.
func TestStore_LeftoverTemporaryFilesAreRemovedOnlyWhereTheLockIsHeld(t *testing.T) {
	t.Parallel()

	// what is not ".tmp-" and exactly 16 lower case hex digits is somebody else's, in both directories
	lookalikes := []string{
		".tmp-0123456789abcde", ".tmp-0123456789abcdef0", ".tmp-0123456789ABCDEF", ".tmp-0123456789abcdeg",
		".tmp-", "tmp-0123456789abcdef",
	}

	tests := []struct {
		name      string
		wantNames []string
		noLock    bool
	}{
		{
			name: "with a lock",
			wantNames: []string{
				versionName,
				snapshotName,
				objectFile(contentAlpha),
				tmpUserObject,
				notesObject,
				foreignTmp, "objects/" + foreignTmp, "objects/.tmp-1",
			},
		},
		{
			name: "without a lock", noLock: true,
			wantNames: []string{
				versionName, snapshotName, objectFile(contentAlpha), tmpUserObject, notesObject,
				foreignTmp, "objects/" + foreignTmp, "objects/.tmp-1",
				"objects/" + tmpLeftover, tmpLeftover,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}, noLock: tt.noLock}
			run := openStore(t, fsys, statedirConfig())
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))

			disk.write("objects/"+tmpLeftover, []byte("half"))
			disk.write(tmpLeftover, []byte("half"))
			disk.write(foreignTmp, []byte("another tool"))
			disk.write("objects/"+foreignTmp, []byte("another tool"))
			disk.write("objects/.tmp-1", []byte("legacy, foreign"))
			disk.write(tmpUserObject, []byte("mine"))
			disk.write(notesObject, []byte("mine"))

			want := slices.Clone(tt.wantNames)

			for _, name := range lookalikes {
				disk.write(name, []byte("another tool"))
				disk.write("objects/"+name, []byte("another tool"))

				want = append(want, name, "objects/"+name)
			}

			run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha))

			assert.ElementsMatch(t, want, disk.names())
		})
	}
}

// TestNew_AVersionThatAppearsWhileTheDirectoryIsInspectedIsRead: on a system without a lock a second writer can create
// the layout between the read of VERSION and the listing of the directory. The listing then shows its files, and
// the directory is not mistaken for a foreign one: VERSION is read again.
func TestNew_AVersionThatAppearsWhileTheDirectoryIsInspectedIsRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		appears string
		name    string
	}{
		{name: "the version of this layout", appears: "semaphore-snapshot-state 1\n"},
		{name: "a foreign version", appears: foreignLayout, wantErr: statedir.ErrForeignVersion},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}, noLock: true}
			fsys.beforeList = func() {
				disk.write(versionName, []byte(tt.appears))
				disk.write("objects/"+sumOf(contentAlpha), []byte(contentAlpha))
			}

			store, err := statedir.New(t.Context(), statedir.Config{FS: fsys, Dir: stateDirName})

			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantErr == nil, store != nil)

			if store != nil {
				require.NoError(t, store.Close())
			}
		})
	}
}

func TestStore_RoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantRestore wantRestored
		persist     cachestate.Persist
		wantStatus  cachestate.StateStatus
	}{
		{
			name:        "no objects: only the snapshot",
			persist:     persistOf(`"e0"`, "snapshot-0"),
			wantRestore: wantRestored{etag: `"e0"`, snapshot: "snapshot-0"},
			wantStatus:  cachestate.StateStatus{Enabled: true, Restore: cachestate.RestoreRestored},
		},
		{
			name:    "ok objects, two names with one content are one object",
			persist: persistOf(etagOne, snapshotOne, contentAlpha, contentBeta, contentAlpha),
			wantRestore: wantRestored{
				etag:     etagOne,
				snapshot: snapshotOne,
				objects:  []string{contentAlpha, contentBeta},
			},
			wantStatus: cachestate.StateStatus{
				Enabled: true, Restore: cachestate.RestoreRestored, RestoredObjects: 2,
			},
		},
		{
			name:    "stale content is kept, an object that never loaded is not saved",
			persist: withMissing(withStale(persistOf(etagTwo, snapshotTwo, contentAlpha), "old-beta")),
			wantRestore: wantRestored{
				etag:     etagTwo,
				snapshot: snapshotTwo,
				objects:  []string{contentAlpha, "old-beta"},
			},
			wantStatus: cachestate.StateStatus{
				Enabled: true, Restore: cachestate.RestoreRestored, RestoredObjects: 2,
			},
		},
		{
			name:        "a stale content that equals an ok one is saved once",
			persist:     withStale(persistOf(`"e3"`, "snapshot-3", contentAlpha), contentAlpha),
			wantRestore: wantRestored{etag: `"e3"`, snapshot: "snapshot-3", objects: []string{contentAlpha}},
			wantStatus: cachestate.StateStatus{
				Enabled: true, Restore: cachestate.RestoreRestored, RestoredObjects: 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}}

			first := openStore(t, fsys, statedirConfig())
			first.saveAndFlush(tt.persist)
			first.close()

			restored, status, err := restoreOf(t, fsys)
			require.NoError(t, err)
			assertRestored(t, tt.wantRestore, restored)
			assert.Equal(t, tt.wantStatus, status)
		})
	}
}

func TestStore_WritesNothingWhenNothingChanged(t *testing.T) {
	t.Parallel()

	fsys := &memFS{disk: newMemDisk(), faults: &faults{}}
	run := openStore(t, fsys, statedirConfig())
	persist := persistOf(etagOne, snapshotOne, contentAlpha, contentBeta)

	run.saveAndFlush(persist)

	first := fsys.faults.steps
	require.Positive(t, first)

	status := run.store.Hooks().StateStatus()
	assert.Equal(t, uint64(1), status.Saves)
	assert.Equal(t, fixedNow(), status.LastSave)

	// the same snapshot again (the reader saves after every published snapshot): no file operation at all
	run.saveAndFlush(persist)

	assert.Equal(t, first, fsys.faults.steps, "no file operation for an unchanged state")
	assert.Equal(t, uint64(1), run.store.Hooks().StateStatus().Saves)
}

func TestStore_RestoreOfAnEmptyDirectory(t *testing.T) {
	t.Parallel()

	fsys := &memFS{disk: newMemDisk(), faults: &faults{}}

	restored, status, err := restoreOf(t, fsys)
	require.ErrorIs(t, err, cachestate.ErrNothingRestored)
	assert.Nil(t, restored)
	assert.Equal(t, cachestate.StateStatus{Enabled: true, Restore: cachestate.RestoreEmpty}, status)
}

func TestStore_StaleNamesAreSavedWithTheEntryTheyAreServedFrom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantStale []cachestate.StaleObject
		cfg       statedir.Config
	}{
		{
			name: "the stale name and its content come back",
			wantStale: []cachestate.StaleObject{{
				Name: "stale-0", Kind: "flags", Format: "json", Checksum: flagspec.ChecksumOf([]byte("old-beta")),
			}},
		},
		{name: "a stale content that the budget dropped is not listed", cfg: statedir.Config{MaxBytes: 5}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fsys := &memFS{disk: newMemDisk(), faults: &faults{}}
			first := openStore(t, fsys, tt.cfg)
			first.saveAndFlush(withStale(persistOf(etagOne, snapshotOne, contentAlpha), "old-beta"))
			first.close()

			restored, _, err := restoreOf(t, fsys)
			require.NoError(t, err)
			assert.Equal(t, tt.wantStale, restored.Stale)
		})
	}
}
