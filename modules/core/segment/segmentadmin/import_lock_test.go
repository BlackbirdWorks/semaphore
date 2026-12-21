package segmentadmin_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestImport_lockLife: the lock of an import lives LockTTL (one minute by default), never the life of the temporary
// key, at the start and after every batch.
func TestImport_lockLife(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		opts     segmentadmin.ImportOptions
		wantLock time.Duration
		wantTemp time.Duration
	}{
		{name: "defaults", wantLock: time.Minute, wantTemp: time.Hour},
		{
			name: "long temp ttl does not hold the lock",
			opts: segmentadmin.ImportOptions{
				TempTTL:     6 * time.Hour,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantLock: time.Minute,
			wantTemp: 6 * time.Hour,
		},
		{
			name: "own lock ttl",
			opts: segmentadmin.ImportOptions{
				LockTTL:     20 * time.Second,
				TempTTL:     2 * time.Hour,
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
			wantLock: 20 * time.Second,
			wantTemp: 2 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()

			var locks, temps []time.Duration

			src := &genSource{n: 4, onLine: func(int) {
				locks = append(locks, store.TTLOf(lockKey))
				temps = append(temps, store.TTLOf(tmpKey))
			}}

			reader, err := segmentadmin.NewReader(src, segmentadmin.ReaderOptions{})
			require.NoError(t, err)

			tt.opts.Token, tt.opts.BatchSize = runToken, 1

			_, err = segmentadmin.Import(t.Context(), store, vipTarget(), reader, &tt.opts)
			require.NoError(t, err)

			// lines 1 to 4 and the end: the lock is taken before line 1, every later look is after a batch
			require.Len(t, locks, 5)

			for i, got := range locks {
				assert.Equal(t, tt.wantLock, got, "lock ttl at look %d", i)
			}

			// the key does not exist before the first batch (no expiry is recorded); every batch after it sets the
			// expiry again, so the key is never without one while the import runs
			wantTemps := []time.Duration{0, tt.wantTemp, tt.wantTemp, tt.wantTemp, tt.wantTemp}
			assert.Equal(t, wantTemps, temps, "the temporary key has its own ttl from the first batch to the end")
		})
	}
}

// TestImport_deadRunLockEnds: a run that dies after it took the lock leaves it for one minute, not for the ttl of the
// temporary key; the next import runs once that minute has passed, and is refused before.
func TestImport_deadRunLockEnds(t *testing.T) {
	t.Parallel()

	store := admintest.New()

	// the dead run: it took the lock with the defaults and never released it
	held, err := store.Lock(t.Context(), lockKey, otherToken, segmentadmin.DefaultLockTTL)
	require.NoError(t, err)
	require.True(t, held)
	assert.Equal(t, time.Minute, store.TTLOf(lockKey))

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		store,
		vipTarget(),
		reader,
		&segmentadmin.ImportOptions{
			Token:       runToken,
			AfterLock:   nil,
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.ErrorIs(t, err, segmentadmin.ErrImportRunning, "refused while the lock lives")

	store.Delete(lockKey) // the minute has passed: the server removed the key

	reader, err = segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		store,
		vipTarget(),
		reader,
		&segmentadmin.ImportOptions{
			Token:       runToken,
			AfterLock:   nil,
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, store.Members(liveKey))
}

// TestImport_renewFindsLockGone: the lock ended while the input was slow: the run stops with ErrLockLost, and stages
// nothing more.
func TestImport_renewFindsLockGone(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		store := admintest.New()

		src := &genSource{n: 4, onLine: func(line int) {
			if line == 3 {
				ctl.StepElapsed(25 * time.Second)
				store.Delete(lockKey)
			}
		}}

		reader, err := segmentadmin.NewReader(src, segmentadmin.ReaderOptions{})
		require.NoError(t, err)

		_, err = segmentadmin.Import(
			t.Context(),
			store,
			vipTarget(),
			reader,
			&segmentadmin.ImportOptions{
				Token:       runToken,
				BatchSize:   2,
				AfterLock:   nil,
				Fingerprint: "",
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		)
		require.ErrorIs(t, err, segmentadmin.ErrLockLost)
		assert.Empty(t, store.Members(liveKey))
	})
}

// TestImport_readOnly: a replica refuses the first write; the error is typed, nothing is written and no cleanup note
// is raised for a key that was never made.
func TestImport_readOnly(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	_, err := store.Seed(t.Context(), liveKey, []string{"x"}, 0)
	require.NoError(t, err)

	store.ReadOnly()

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	rep, err := segmentadmin.Import(
		t.Context(),
		store,
		vipTarget(),
		reader,
		&segmentadmin.ImportOptions{
			Token:       runToken,
			AfterLock:   nil,
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.ErrorIs(t, err, segmentadmin.ErrReadOnly)
	require.ErrorIs(t, err, segmentadmin.ErrStore)
	assert.False(t, rep.CleanupFailed, "no temporary key was made")
	assert.False(t, rep.LockLeft, "no lock was taken")
	assert.Equal(t, []string{"x"}, store.Members(liveKey))
	assert.Equal(t, []string{liveKey}, store.Keys())
}
