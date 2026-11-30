//go:build unix

package statedir_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader/statedir"
)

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
		store, err := statedir.New(statedir.Config{FS: first, Dir: dir})
		firstDone <- result{store, err}
	}()

	await(firstLocked)

	go func() {
		store, err := statedir.New(statedir.Config{FS: second, Dir: dir})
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

	third, err := statedir.New(statedir.Config{FS: statedir.NewOSFS(), Dir: dir})

	require.ErrorIs(t, err, statedir.ErrLocked, "a third opener is refused while the second holds the directory")
	assert.Nil(t, third)
}

// receive returns what an opener sent, failing the test when it does not come before ctx ends.
func receive[T any](ctx context.Context, t *testing.T, ch <-chan T) T { //nolint:ireturn // a generic helper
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

var errStepMissing = errors.New("a step of the arrangement did not happen")

// hookedFS is the file system of the process with two hooks on the lock of its roots: afterLock runs when a lock was
// taken, before Lock returns, and afterRelease when it was released. Each runs at most once.
type hookedFS struct {
	afterLock    func()
	afterRelease func()
	inner        statedir.OSFS
}

func (h *hookedFS) Open(dir string) (statedir.Root, error) { //nolint:ireturn // implements the FS seam
	root, err := h.inner.Open(dir)
	if err != nil {
		return nil, err
	}

	return &hookedRoot{Root: root, fs: h}, nil
}

type hookedRoot struct {
	statedir.Root

	fs       *hookedFS
	locked   sync.Once
	released sync.Once
}

func (r *hookedRoot) Lock() (func() error, bool, error) {
	release, created, err := r.Root.Lock()
	if err != nil {
		return nil, false, err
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

// The optional methods of the root that the store asks for are the ones of the root underneath.
func (r *hookedRoot) UnlinkWhileLocked() bool {
	held, ok := r.Root.(interface{ UnlinkWhileLocked() bool })

	return ok && held.UnlinkWhileLocked()
}

func (r *hookedRoot) Exclusive() bool {
	held, ok := r.Root.(interface{ Exclusive() bool })

	return ok && held.Exclusive()
}

func (r *hookedRoot) ParentSync() string {
	held, ok := r.Root.(interface{ ParentSync() string })
	if !ok {
		return ""
	}

	return held.ParentSync()
}
