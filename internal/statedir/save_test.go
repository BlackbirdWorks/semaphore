package statedir_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/statedir"
)

// crashMode is one way of crashing: what the disk keeps (the process died, or the power was cut), when the new state
// is found, and what was saved before.
type crashMode struct {
	survive func(*memDisk) *memDisk
	// newFrom is the first step from which the new state is found, given the steps of the rename of the snapshot and
	// of the flush of the directory after it
	newFrom    func(snapshotRename, syncRoot int) int
	old        *cachestate.Persist
	wantOldErr error
	name       string
	wantOld    wantRestored
}

// saveFailure is a failure of the file system during a save, and the reason the status reports it under. A nil
// failStep fails the creation of the first object.
type saveFailure struct {
	err        error
	failStep   func(t *testing.T, ops []string) int
	name       string
	wantReason string
}

// firstStep finds the first operation that starts with prefix.
func firstStep(prefix string) func(*testing.T, []string) int {
	return func(t *testing.T, ops []string) int {
		t.Helper()

		return stepOf(t, ops, prefix, 1)
	}
}

// onSnapshotFile finds the last operation that starts with prefix before the rename of the snapshot: the one on the
// temporary file of the snapshot.
func onSnapshotFile(prefix string) func(*testing.T, []string) int {
	return func(t *testing.T, ops []string) int {
		t.Helper()

		return stepBefore(t, ops, prefix, stepOf(t, ops, opRenameMan, 1))
	}
}

// stepBefore is the 1-based step of the last operation that starts with prefix before step limit.
func stepBefore(tb testing.TB, ops []string, prefix string, limit int) int {
	tb.Helper()

	for i := limit - 2; i >= 0; i-- {
		if strings.HasPrefix(ops[i], prefix) {
			return i + 1
		}
	}

	require.FailNow(tb, "operation not found", prefix)

	return 0
}

// stepOf is the 1-based step of the first operation that starts with prefix, at or after from (1-based).
func stepOf(tb testing.TB, ops []string, prefix string, from int) int {
	tb.Helper()

	for i := from - 1; i < len(ops); i++ {
		if strings.HasPrefix(ops[i], prefix) {
			return i + 1
		}
	}

	require.FailNow(tb, "operation not found", prefix)

	return 0
}

// TestStore_CrashAtEveryStep stops the process at each file operation of a save in turn (every operation after
// the failing one fails too, and a failing write is torn: half of it reaches the file) and checks what the next
// start finds: the old state before the rename of the snapshot, the new one after it, nothing else. With powerLoss
// the disk also forgets everything that was not made durable (file data that was not synced, a directory entry that
// was not synced): the old state is then found until the directory sync that follows the rename of the snapshot,
// the new one after it. A file with unsynced data, or an entry of a directory that was not synced, is never
// mistaken for valid content: it fails its digest or its checksum and is ignored.
func TestStore_CrashAtEveryStep(t *testing.T) {
	t.Parallel()

	stateA := persistOf(`"eA"`, "snapshot-A", "a-only", contentShared)
	stateB := persistOf(etagB, snapshotB, "b-only", contentShared)
	wantA := wantRestored{etag: `"eA"`, snapshot: "snapshot-A", objects: []string{"a-only", contentShared}}
	wantB := wantRestored{etag: etagB, snapshot: snapshotB, objects: []string{"b-only", contentShared}}

	deathNewFrom := func(snapshotRename, _ int) int { return snapshotRename }
	lossNewFrom := func(_, syncRoot int) int { return syncRoot }
	keep := func(d *memDisk) *memDisk { return d }
	lose := func(d *memDisk) *memDisk { return d.powerLoss() }

	tests := []crashMode{
		{name: "process death/old state", survive: keep, newFrom: deathNewFrom, old: &stateA, wantOld: wantA},
		{
			name: "process death/no old state", survive: keep, newFrom: deathNewFrom,
			wantOldErr: cachestate.ErrNothingRestored, wantOld: nothingRestored(),
		},
		{name: "power loss/old state", survive: lose, newFrom: lossNewFrom, old: &stateA, wantOld: wantA},
		{
			name: "power loss/no old state", survive: lose, newFrom: lossNewFrom,
			wantOldErr: cachestate.ErrNothingRestored, wantOld: nothingRestored(),
		},
	}

	for i := range tests {
		runCrashTable(t, &tests[i], stateB, wantB)
	}
}

// restoreStatusOf is the status a restore of what the expectation describes leaves: nothing restored is an empty
// restore, and nothing was discarded (every file that is found is whole).
func restoreStatusOf(want wantRestored) cachestate.StateStatus {
	if want.nothing {
		return cachestate.StateStatus{Enabled: true, Restore: cachestate.RestoreEmpty}
	}

	return cachestate.StateStatus{
		Enabled: true, Restore: cachestate.RestoreRestored, RestoredObjects: len(want.objects),
	}
}

func runCrashTable(
	t *testing.T, mode *crashMode, stateB cachestate.Persist, wantB wantRestored,
) {
	t.Helper()

	// a clean run records the steps
	probe := &faults{}
	probeDisk := newMemDisk()

	if mode.old != nil {
		first := openStore(t, &memFS{disk: probeDisk, faults: &faults{}}, statedirConfig())
		first.saveAndFlush(*mode.old)
		first.close()
	}

	second := openStore(t, &memFS{disk: probeDisk, faults: probe}, statedirConfig())
	second.saveAndFlush(stateB)
	second.close()

	ops := slices.Clone(probe.ops)
	total := len(ops)
	snapshotRename := stepOf(t, ops, opRenameMan, 1)
	syncRoot := stepOf(t, ops, "syncdir .", snapshotRename)
	lastFatal := syncRoot
	newFrom := mode.newFrom(snapshotRename, syncRoot)

	require.GreaterOrEqual(t, total, lastFatal, "the garbage collection comes after the snapshot is durable")

	for step := 1; step <= total+1; step++ {
		t.Run(fmt.Sprintf("%s/step=%d", mode.name, step), func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()

			if mode.old != nil {
				clean := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
				clean.saveAndFlush(*mode.old)
				clean.close()
			}

			crashing := &faults{failAt: step, crash: true, err: syscall.EIO}
			run := openStore(t, &memFS{disk: disk, faults: crashing}, statedirConfig())
			run.saveAndFlush(stateB)

			status := run.store.Hooks().StateStatus()
			run.close()

			// the save reports the failure of every step up to the durable snapshot, with the reason io; the
			// garbage collection after it is best effort, and a save that got through it reports nothing
			wantSave := cachestate.StateStatus{Enabled: true, Saves: 1, LastSave: fixedNow()}
			if step <= lastFatal {
				wantSave.SaveErrors, wantSave.LastSaveError = 1, statedir.ReasonIO
			}

			assert.Equal(t, wantSave, status, "the status of the save at this step")

			disk = mode.survive(disk)

			restored, restoreStatus, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})

			wantErr, want := mode.wantOldErr, mode.wantOld
			if step > newFrom {
				wantErr, want = nil, wantB
			}

			assertRestore(t, want, wantErr, restored, err)
			assert.Equal(t, restoreStatusOf(want), restoreStatus, "the status of the restore")

			// after the crash the next save cleans up: exactly the files of the new state are left
			again := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
			again.saveAndFlush(stateB)
			again.close()

			assert.Equal(t,
				[]string{versionName, objectFile("b-only"), objectFile(contentShared), snapshotName}, disk.names())
		})
	}
}

func TestStore_SaveFailuresAreReportedAndTheNextSaveRecovers(t *testing.T) {
	t.Parallel()

	stateB := persistOf(etagB, snapshotB, "b1", "b2")
	stateC := persistOf(`"eC"`, "snapshot-C", "c1", "b2")

	tests := slices.Concat([]saveFailure{
		{
			name:       "disk full on write",
			failStep:   firstStep("write objects/"),
			err:        syscall.ENOSPC,
			wantReason: statedir.ReasonNoSpace,
		},
		{
			name:       "disk full on create",
			failStep:   firstStep(opCreateObj),
			err:        syscall.ENOSPC,
			wantReason: statedir.ReasonNoSpace,
		},
		{
			name:       "a wrapped full disk",
			failStep:   firstStep(opCreateObj),
			err:        fmt.Errorf("write: %w", syscall.ENOSPC),
			wantReason: statedir.ReasonNoSpace,
		},
		{
			name:       "EIO on write of the snapshot",
			failStep:   onSnapshotFile("write .tmp-"),
			err:        syscall.EIO,
			wantReason: "io",
		},
		{name: "fsync of an object fails", failStep: firstStep("sync objects/"), err: syscall.EIO, wantReason: "io"},
		{
			name:       "fsync of the snapshot fails",
			failStep:   onSnapshotFile("sync .tmp-"),
			err:        syscall.EIO,
			wantReason: "io",
		},
		{name: "rename of the snapshot fails", failStep: firstStep(opRenameMan), err: syscall.EIO, wantReason: "io"},
		{
			name:       "fsync of the directory fails",
			failStep:   firstStep("syncdir objects"),
			err:        syscall.EIO,
			wantReason: "io",
		},
		{
			name:       "read-only file system",
			failStep:   firstStep(opCreateObj),
			err:        syscall.EROFS,
			wantReason: statedir.ReasonDenied,
		},
		{
			name:       "permission denied",
			failStep:   onSnapshotFile("create .tmp-"),
			err:        syscall.EACCES,
			wantReason: statedir.ReasonDenied,
		},
	}, platformFailures())

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.failStep == nil {
				tt.failStep = firstStep(opCreateObj)
			}

			// a probe finds the step of the operation
			probe := &faults{}
			p := openStore(t, &memFS{disk: newMemDisk(), faults: probe}, statedirConfig())
			p.saveAndFlush(stateB)
			p.close()

			// only that step fails; the operations after it work
			disk := newMemDisk()
			fault := &faults{failAt: tt.failStep(t, probe.ops), err: tt.err}
			run := openStore(t, &memFS{disk: disk, faults: fault}, statedirConfig())

			run.saveAndFlush(stateB)

			status := run.store.Hooks().StateStatus()
			assert.Equal(t, uint64(1), status.Saves)
			assert.Equal(t, uint64(1), status.SaveErrors)
			assert.Equal(t, tt.wantReason, status.LastSaveError)

			// polling goes on: the next snapshot is saved and the state is exactly that one
			run.saveAndFlush(stateC)

			status = run.store.Hooks().StateStatus()
			assert.Equal(t, uint64(2), status.Saves)
			assert.Equal(t, uint64(1), status.SaveErrors)
			assert.Empty(t, status.LastSaveError)
			assert.False(t, status.Pending)

			run.close()

			restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
			require.NoError(t, err)
			assertRestored(
				t,
				wantRestored{etag: `"eC"`, snapshot: "snapshot-C", objects: []string{"c1", "b2"}},
				restored,
			)
		})
	}
}

// TestStore_SaveOperationOrder asserts the order of the file operations of a save, which is the whole crash-safety
// argument: every file is flushed before its rename; the objects directory is flushed after the last object rename
// and before the snapshot is written; the snapshot is flushed, renamed, and the directory flushed after it; the
// garbage collection comes last.
func TestStore_SaveOperationOrder(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()

	first := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
	first.saveAndFlush(persistOf(`"eA"`, "snapshot-A", "a-only", contentShared))
	first.close()

	probe := &faults{}
	second := openStore(t, &memFS{disk: disk, faults: probe}, statedirConfig())

	_, err := second.store.Hooks().Restore(t.Context())
	require.NoError(t, err)

	second.saveAndFlush(persistOf(etagB, snapshotB, "b-only", contentShared))
	second.close()

	ops := probe.ops

	// every rename of a file comes right after the flush and the close of that file
	renames := 0

	for i, op := range ops {
		if !strings.HasPrefix(op, "rename ") {
			continue
		}

		renames++

		require.GreaterOrEqual(t, i, 2)
		assert.True(
			t,
			strings.HasPrefix(ops[i-2], "sync "),
			"the file is flushed before it is renamed: %q",
			ops[i-2:i+1],
		)
		assert.True(t, strings.HasPrefix(ops[i-1], "close "), "and closed: %q", ops[i-2:i+1])
	}

	assert.Equal(t, 2, renames, "one object and the snapshot")

	lastObject := stepBefore(t, ops, "rename objects/", stepOf(t, ops, opRenameMan, 1))
	syncObjects := stepOf(t, ops, "syncdir objects", lastObject)
	snapshotSync := stepOf(t, ops, "sync .tmp-", syncObjects)
	snapshotRename := stepOf(t, ops, opRenameMan, 1)
	syncRoot := stepOf(t, ops, "syncdir .", snapshotRename)
	collect := stepOf(t, ops, "remove objects/"+sumOf("a-only"), syncRoot)

	assert.Less(t, lastObject, syncObjects, "the objects directory is flushed after the last object is renamed")
	assert.Less(t, syncObjects, snapshotSync, "and before the snapshot is written")
	assert.Less(t, snapshotSync, snapshotRename)
	assert.Less(t, snapshotRename, syncRoot, "the directory is flushed after the snapshot is renamed")
	assert.Less(t, syncRoot, collect, "the garbage collection comes after the new snapshot is durable")

	// nothing but removals follows the first removal of the collection
	for _, op := range ops[collect-1:] {
		assert.True(
			t,
			strings.HasPrefix(op, "remove ") || strings.HasPrefix(op, "syncdir objects"),
			"after the collection: %s",
			op,
		)
	}
}

// objectsOnDisk is the set of the object files of a cache directory, by content (the contents given).
func objectsOnDisk(tb testing.TB, dir string, contents ...string) []string {
	tb.Helper()

	var present []string

	for _, content := range contents {
		info, err := os.Lstat(filepath.Join(dir, "objects", sumOf(content)))
		if err == nil && info.Mode().IsRegular() {
			present = append(present, content)
		}
	}

	return present
}

// TestStore_ASaveNeverRemovesAnObjectTheSnapshotStillNeeds is the invariant of the budget and of the blocked
// destinations: after a save, successful or partial, every object that the new snapshot references, that was on disk
// before, and that the budget allows, is still on disk. A destination that cannot be written (a directory with
// content under the name) is left out before the budget is applied, so it never takes the place of an object that
// could be kept.
func TestStore_ASaveNeverRemovesAnObjectTheSnapshotStillNeeds(t *testing.T) {
	t.Parallel()

	big := strings.Repeat("X", 10)
	small := strings.Repeat("Y", 4)
	mid := strings.Repeat("Z", 6)

	tests := []struct {
		name        string
		first       cachestate.Persist
		second      cachestate.Persist
		blocked     []string
		wantOnDisk  []string
		wantKept    []string
		budget      int64
		wantPartial bool
	}{
		{
			name: "a blocked object takes the last slot of the budget: the old object stays", budget: 10,
			first:  persistOf(etagOne, snapshotOne, big),
			second: persistOf(etagTwo, snapshotTwo, big, small), blocked: []string{small},
			wantOnDisk: []string{big}, wantPartial: true, wantKept: []string{big},
		},
		{
			name: "over the budget the objects on disk are kept first", budget: 10,
			first:      persistOf(etagOne, snapshotOne, big),
			second:     persistOf(etagTwo, snapshotTwo, big, small),
			wantOnDisk: []string{big}, wantPartial: true, wantKept: []string{big},
		},
		{
			name: "a blocked object is left out, the others are saved", budget: 100,
			first:  persistOf(etagOne, snapshotOne, big, small),
			second: persistOf(etagTwo, snapshotTwo, big, small, mid), blocked: []string{mid},
			wantOnDisk: []string{big, small}, wantPartial: true, wantKept: []string{big, small},
		},
		{
			name: "everything fits and nothing is blocked", budget: 100,
			first:      persistOf(etagOne, snapshotOne, big),
			second:     persistOf(etagTwo, snapshotTwo, big, small, mid),
			wantOnDisk: []string{big, small, mid}, wantKept: []string{big},
		},
		{
			name: "a stale object that fits is kept next to the current one", budget: 14,
			first:      persistOf(etagOne, snapshotOne, big),
			second:     withStale(persistOf(etagTwo, snapshotTwo, big), small),
			wantOnDisk: []string{big, small}, wantKept: []string{big},
		},
		{
			name: "a blocked stale object is left out and the save is not partial", budget: 100,
			first:  persistOf(etagOne, snapshotOne, big),
			second: withStale(persistOf(etagTwo, snapshotTwo, big), small), blocked: []string{small},
			wantOnDisk: []string{big}, wantKept: []string{big},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := filepath.Join(t.TempDir(), "state")
			run := openStore(t, newNoSyncOSFS(), statedir.Config{Dir: dir, MaxBytes: tt.budget})
			run.saveAndFlush(tt.first)

			for _, content := range tt.blocked {
				name := filepath.Join(dir, "objects", sumOf(content))
				require.NoError(t, os.MkdirAll(name, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(name, "keep"), []byte("mine"), 0o600))
			}

			run.saveAndFlush(tt.second)

			status := run.store.Hooks().StateStatus()
			assert.Empty(t, status.LastSaveError)
			assert.Equal(t, tt.wantPartial, status.LastSavePartial)

			all := []string{big, small, mid}
			assert.ElementsMatch(t, tt.wantOnDisk, objectsOnDisk(t, dir, all...))

			for _, content := range tt.wantKept {
				assert.Contains(t, objectsOnDisk(t, dir, all...), content, "needed by the snapshot, on disk before")
			}

			for _, content := range tt.blocked {
				kept, err := os.ReadFile(filepath.Join(dir, "objects", sumOf(content), "keep"))
				require.NoError(t, err)
				assert.Equal(t, "mine", string(kept), "a directory with content is never removed")
			}

			run.close()

			// and the snapshot copy names exactly what is on disk: a restart restores it
			store, err := statedir.New(t.Context(), statedir.Config{Dir: dir, MaxBytes: tt.budget})
			require.NoError(t, err)

			defer func() { require.NoError(t, store.Close()) }()

			restored, err := store.Hooks().Restore(t.Context())
			require.NoError(t, err)
			assert.Zero(t, store.Hooks().StateStatus().DiscardedObjects)
			assert.Len(t, restored.Objects, len(tt.wantOnDisk))
		})
	}
}

// TestStore_AFailedWriteDoesNotChangeWhatTheBudgetKeeps: a write that fails forgets which files are known to be
// durable (so they are written again), but not which files are there: the budget priority is taken from the
// directory, so the retry of the same snapshot keeps the object that is on disk and needed, exactly as an
// uninterrupted save would. Without that, the retry of an over-budget snapshot prefers the smaller new object and
// removes the one that was there.
func TestStore_AFailedWriteDoesNotChangeWhatTheBudgetKeeps(t *testing.T) {
	t.Parallel()

	big := strings.Repeat("X", 10)
	small := strings.Repeat("Y", 4)
	mid := strings.Repeat("Z", 6)

	tests := []struct {
		name       string
		failOp     string
		first      cachestate.Persist
		second     cachestate.Persist
		wantOnDisk []string
		budget     int64
	}{
		{
			name: "the snapshot write fails, the retry is over budget", budget: 10,
			first:  persistOf(etagOne, snapshotOne, big),
			second: persistOf(etagTwo, snapshotTwo, big, small), failOp: opRenameMan,
			wantOnDisk: []string{big},
		},
		{
			name: "the write of a new object fails, the retry fits", budget: 10,
			first:  persistOf(etagOne, snapshotOne, mid),
			second: persistOf(etagTwo, snapshotTwo, mid, small), failOp: opCreateObj,
			wantOnDisk: []string{mid, small},
		},
		{
			name: "the snapshot write fails, the retry is over budget with a bigger new object", budget: 10,
			first:  persistOf(etagOne, snapshotOne, mid),
			second: persistOf(etagTwo, snapshotTwo, mid, big), failOp: opRenameMan,
			wantOnDisk: []string{mid},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// the steps of the second save, in an uninterrupted run
			probe := &faults{}
			probing := openStore(t, &memFS{disk: newMemDisk(), faults: probe}, statedir.Config{MaxBytes: tt.budget})
			probing.saveAndFlush(tt.first)
			probe.reset()
			probing.saveAndFlush(tt.second)

			probing.close()

			failAt := stepOf(t, probe.ops, tt.failOp, 1)

			disk := newMemDisk()
			fault := &faults{}
			run := openStore(t, &memFS{disk: disk, faults: fault}, statedir.Config{MaxBytes: tt.budget})
			run.saveAndFlush(tt.first)

			fault.reset()
			fault.failAt, fault.err = failAt, syscall.EIO

			run.saveAndFlush(tt.second)
			require.Equal(t, uint64(1), run.store.Hooks().StateStatus().SaveErrors, "the second save fails")

			// the retry of the same snapshot
			run.saveAndFlush(tt.second)

			status := run.store.Hooks().StateStatus()
			assert.Empty(t, status.LastSaveError)
			assert.Equal(t, uint64(1), status.SaveErrors)

			var onDisk []string

			for _, content := range []string{big, small, mid} {
				if _, there := disk.read(objectFile(content)); there {
					onDisk = append(onDisk, content)
				}
			}

			assert.ElementsMatch(t, tt.wantOnDisk, onDisk)
			run.close()

			restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
			require.NoError(t, err)
			assertRestored(t, wantRestored{etag: etagTwo, snapshot: snapshotTwo, objects: tt.wantOnDisk}, restored)
		})
	}
}

func TestStore_RebuildsWhatVanishedWhileRunning(t *testing.T) {
	t.Parallel()

	tests := []struct {
		vanish func(*memDisk)
		name   string
	}{
		{name: "the objects directory", vanish: func(d *memDisk) { d.removeObjectsDir() }},
		{
			name: "the whole directory",
			vanish: func(d *memDisk) {
				for _, name := range d.names() {
					d.remove(name)
				}

				d.removeObjectsDir()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}}
			run := openStore(t, fsys, statedirConfig())
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentShared))

			tt.vanish(disk)

			// the next save rebuilds the layout and writes every object again: the one that did not change too
			run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentBeta, contentShared))

			status := run.store.Hooks().StateStatus()
			assert.Empty(t, status.LastSaveError)
			assert.Zero(t, status.SaveErrors)
			assert.Equal(t, uint64(2), status.Saves)
			run.close()

			restored, _, err := restoreOf(t, fsys)
			require.NoError(t, err)
			assertRestored(t, wantRestored{
				etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentBeta, contentShared},
			}, restored)
		})
	}
}

func TestStore_DoesNotTrustItsMemoryAfterAFailedSave(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()
	fault := &faults{}
	fsys := &memFS{disk: disk, faults: fault}
	run := openStore(t, fsys, statedirConfig())
	stateB := persistOf(etagB, snapshotB, contentAlpha, contentShared)

	run.saveAndFlush(stateB)

	// the objects are lost behind our back, and then a save of another state fails
	disk.removeObjectsDir()

	fault.reset()
	fault.failAt, fault.err = 1, syscall.EIO

	run.saveAndFlush(persistOf(`"eC"`, "snapshot-C", contentBeta))
	require.Equal(t, uint64(1), run.store.Hooks().StateStatus().SaveErrors)

	// the same state as the first save again: its digest is the one the store wrote before, and what it believed
	// about the disk is wrong. It must write everything again.
	run.saveAndFlush(stateB)
	run.close()

	assert.Equal(t, uint64(3), run.store.Hooks().StateStatus().Saves, "three writes: ok, failed, ok")

	restored, status, err := restoreOf(t, fsys)
	require.NoError(t, err)
	assert.Equal(t, 0, status.DiscardedObjects)
	assertRestored(t, wantRestored{
		etag: etagB, snapshot: snapshotB, objects: []string{contentAlpha, contentShared},
	}, restored)
}

func TestStore_ARestartRewritesAnObjectFileThatWentMissing(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()
	fsys := &memFS{disk: disk, faults: &faults{}}
	persist := persistOf(etagOne, snapshotOne, contentAlpha, contentBeta)

	first := openStore(t, fsys, statedirConfig())
	first.saveAndFlush(persist)
	first.close()

	disk.remove(objectFile(contentBeta))

	second := openStore(t, fsys, statedirConfig())

	restored, err := second.store.Hooks().Restore(t.Context())
	require.NoError(t, err)
	assertRestored(t, wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}}, restored)
	assert.Equal(t, 1, second.store.Hooks().StateStatus().DiscardedObjects)

	// the reader saves the same state again once it fetched the object: the file is back
	second.saveAndFlush(persist)
	second.close()

	_, there := disk.read(objectFile(contentBeta))
	assert.True(t, there)

	restored, status, err := restoreOf(t, fsys)
	require.NoError(t, err)
	assert.Zero(t, status.DiscardedObjects)
	assertRestored(
		t,
		wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha, contentBeta}},
		restored,
	)
}

func TestStore_ASaveThatAddsNoChecksumStillRebuildsWhatVanished(t *testing.T) {
	t.Parallel()

	changed := persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta)
	unchanged := persistOf(etagOne, snapshotOne, contentAlpha, contentBeta)

	tests := []struct {
		vanish       func(*memDisk)
		second       cachestate.Persist
		name         string
		wantRestored wantRestored
	}{
		{
			name: "the objects directory", vanish: func(d *memDisk) { d.removeObjectsDir() }, second: changed,
			wantRestored: wantRestored{
				etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha, contentBeta},
			},
		},
		{
			name: "one object file", vanish: func(d *memDisk) { d.remove(objectFile(contentAlpha)) }, second: changed,
			wantRestored: wantRestored{
				etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha, contentBeta},
			},
		},
		{
			name: "the snapshot copy", vanish: func(d *memDisk) { d.remove(snapshotName) }, second: changed,
			wantRestored: wantRestored{
				etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha, contentBeta},
			},
		},
		{
			name: "an unchanged state with a vanished object file", second: unchanged,
			vanish: func(d *memDisk) { d.remove(objectFile(contentBeta)) },
			wantRestored: wantRestored{
				etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha, contentBeta},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}}
			run := openStore(t, fsys, statedirConfig())
			run.saveAndFlush(unchanged)

			tt.vanish(disk)

			// the next write keeps every checksum, and so writes no new object by the book
			run.saveAndFlush(tt.second)
			assert.Empty(t, run.store.Hooks().StateStatus().LastSaveError)
			run.close()

			restored, status, err := restoreOf(t, fsys)
			require.NoError(t, err)
			assert.Zero(t, status.DiscardedObjects)
			assertRestore(t, tt.wantRestored, nil, restored, err)
		})
	}
}

func TestStore_ALostDirectoryIsOpenedAgainByALaterSave(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()
	probe := &faults{}
	p := openStore(t, &memFS{disk: newMemDisk(), faults: probe}, statedirConfig())
	p.saveAndFlush(persistOf(etagB, snapshotB, contentBeta))
	p.close()

	// the first write operation that touches the directory finds it gone, and opening it again fails once
	fault := &faults{failAt: stepOf(t, probe.ops, "create objects/", 1), err: fs.ErrNotExist}
	fsys := &memFS{disk: disk, faults: fault}
	run := openStore(t, fsys, statedirConfig())

	fsys.failOpens.Store(1)
	run.saveAndFlush(persistOf(etagB, snapshotB, contentBeta))

	status := run.store.Hooks().StateStatus()
	assert.Equal(t, uint64(1), status.SaveErrors, "the directory could not be opened again")

	// the directory is usable again: the next save opens it and writes everything, though the state is the same
	run.saveAndFlush(persistOf(etagB, snapshotB, contentBeta))

	status = run.store.Hooks().StateStatus()
	assert.Equal(t, uint64(1), status.SaveErrors)
	assert.Empty(t, status.LastSaveError)
	run.close()

	restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
	require.NoError(t, err)
	assertRestored(t, wantRestored{etag: etagB, snapshot: snapshotB, objects: []string{contentBeta}}, restored)
}

// TestStore_AnyFailedWriteMakesTheNextWriteOpenTheDirectoryAgain: after a failed write, whatever the error, the next
// write opens the directory again (a new lock, the symbolic links checked again) before it trusts anything. A
// successful write does not.
func TestStore_AnyFailedWriteMakesTheNextWriteOpenTheDirectoryAgain(t *testing.T) {
	t.Parallel()

	probe := &faults{}
	p := openStore(t, &memFS{disk: newMemDisk(), faults: probe}, statedirConfig())
	p.saveAndFlush(persistOf(etagB, snapshotB, contentBeta))
	p.close()

	tests := []struct {
		name      string
		err       error
		wantOpens []int32
	}{
		{name: "an I/O error", err: syscall.EIO, wantOpens: []int32{1, 2, 2}},
		{name: "a full disk", err: syscall.ENOSPC, wantOpens: []int32{1, 2, 2}},
		{name: "a permission error", err: fs.ErrPermission, wantOpens: []int32{1, 2, 2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fault := &faults{failAt: stepOf(t, probe.ops, "create objects/", 1), err: tt.err}
			fsys := &memFS{disk: newMemDisk(), faults: fault}
			run := openStore(t, fsys, statedirConfig())

			opens := make([]int32, 0, 3)

			// the failing write, the write after it, and a write after a good one
			for _, persist := range []cachestate.Persist{
				persistOf(etagB, snapshotB, contentBeta), persistOf(etagB, snapshotB, contentBeta),
				persistOf(etagTwo, snapshotTwo, contentBeta),
			} {
				run.saveAndFlush(persist)

				opens = append(opens, fsys.opens.Load())
			}

			assert.Equal(t, tt.wantOpens, opens)
			assert.Equal(t, uint64(1), run.store.Hooks().StateStatus().SaveErrors)
		})
	}
}

// TestStore_AFailedWriteMakesTheStoreWriteEverythingAgain: after a write that failed, nothing that is only believed
// about the disk is trusted. An object file that was damaged without changing its name or type (so that a listing
// finds nothing wrong) is written again by the retry, though the store had written it before and would otherwise
// skip it.
func TestStore_AFailedWriteMakesTheStoreWriteEverythingAgain(t *testing.T) {
	t.Parallel()

	first := persistOf(etagOne, snapshotOne, contentAlpha, contentBeta)
	second := persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta)

	damageOf := func(change func([]byte) []byte) func(*memDisk) {
		return func(d *memDisk) {
			data, _ := d.read(objectFile(contentBeta))
			d.write(objectFile(contentBeta), change(data))
		}
	}

	newState := wantRestored{etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha, contentBeta}}

	tests := []struct {
		damage            func(*memDisk)
		name              string
		wantLastSaveError string
		wantRestored      wantRestored
		wantSaveErrors    uint64
		wantDiscarded     int
	}{
		{
			name:         "an object truncated",
			damage:       damageOf(func(data []byte) []byte { return data[:len(data)/2] }),
			wantRestored: newState, wantSaveErrors: 1,
		},
		{
			name: "an object emptied", damage: damageOf(func([]byte) []byte { return nil }),
			wantRestored: newState, wantSaveErrors: 1,
		},
		{
			name: "an object with a flipped byte", damage: damageOf(flipByte),
			wantRestored: newState, wantSaveErrors: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			probe := &faults{}
			probing := openStore(t, &memFS{disk: newMemDisk(), faults: probe}, statedirConfig())
			probing.saveAndFlush(first)
			probe.reset()
			probing.saveAndFlush(second)
			probing.close()

			disk := newMemDisk()
			fault := &faults{}
			fsys := &memFS{disk: disk, faults: fault}
			run := openStore(t, fsys, statedirConfig())
			run.saveAndFlush(first)

			// the object file is damaged in place, and the next write fails before it is done
			tt.damage(disk)

			fault.reset()
			fault.failAt, fault.err = stepOf(t, probe.ops, opRenameMan, 1), syscall.EIO

			run.saveAndFlush(second)
			assert.Equal(t, tt.wantSaveErrors, run.store.Hooks().StateStatus().SaveErrors, "the failing write")

			run.saveAndFlush(second)
			assert.Equal(t, tt.wantLastSaveError, run.store.Hooks().StateStatus().LastSaveError)
			assert.Equal(t, tt.wantSaveErrors, run.store.Hooks().StateStatus().SaveErrors, "no error after the retry")
			run.close()

			restored, status, err := restoreOf(t, fsys)
			assertRestore(t, tt.wantRestored, nil, restored, err)
			assert.Equal(t, tt.wantDiscarded, status.DiscardedObjects, "the damaged object was written again")
		})
	}
}

func TestStore_RetryRequeuesFailedSave(t *testing.T) {
	t.Parallel()

	stateOne := persistOf(etagOne, snapshotOne, contentAlpha)
	stateTwo := persistOf(etagTwo, snapshotTwo, contentBeta)
	stateThree := persistOf(etagB, snapshotB, "gamma")

	tests := []struct {
		name           string
		wantRestored   wantRestored
		wantSaves      uint64
		wantSaveErrors uint64
		supersede      bool
		failSecond     bool
	}{
		{
			name:         "retry after success is a no-op",
			wantSaves:    1,
			wantRestored: wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}},
		},
		{
			name:           "retry after failure saves the failed snapshot",
			failSecond:     true,
			wantSaves:      3,
			wantSaveErrors: 1,
			wantRestored:   wantRestored{etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentBeta}},
		},
		{
			name:           "newer save supersedes failed snapshot so retry does not overwrite it",
			failSecond:     true,
			supersede:      true,
			wantSaves:      3,
			wantSaveErrors: 1,
			wantRestored:   wantRestored{etag: etagB, snapshot: snapshotB, objects: []string{"gamma"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fault := &faults{}
			fsys := &memFS{disk: disk, faults: fault}
			run := openStore(t, fsys, statedirConfig())
			hooks := run.store.Hooks()

			run.saveAndFlush(stateOne)

			if tt.failSecond {
				fault.reset()
				fault.failAt, fault.err = 1, syscall.EACCES

				run.saveAndFlush(stateTwo)
				require.Equal(t, uint64(1), hooks.StateStatus().SaveErrors)
				require.Equal(t, statedir.ReasonDenied, hooks.StateStatus().LastSaveError)
			}

			if tt.supersede {
				run.saveAndFlush(stateThree)
				require.Empty(t, hooks.StateStatus().LastSaveError)
			}

			hooks.Retry()
			run.flush()

			status := hooks.StateStatus()
			assert.Equal(t, tt.wantSaves, status.Saves)
			assert.Equal(t, tt.wantSaveErrors, status.SaveErrors)
			assert.Empty(t, status.LastSaveError)
			assert.False(t, status.Pending)

			run.close()

			restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
			require.NoError(t, err)
			assertRestored(t, tt.wantRestored, restored)
		})
	}
}
