//go:build docker

package segmentadmin_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	dockerBound = 30 * time.Second
	dockerTick  = 50 * time.Millisecond
	minuteMS    = int64(60_000)
)

type lockRig struct {
	store  *valkeyadmin.Store
	client valkey.Client
	raw    *segmenttest.ValkeyRaw
	srv    *segmenttest.Server
}

func newLockRig(t *testing.T) *lockRig {
	t.Helper()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

	client, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(t, err)

	store := valkeyadmin.New(client)
	t.Cleanup(store.Close)

	return &lockRig{store: store, client: client, raw: segmenttest.NewValkeyRaw(client), srv: srv}
}

func (r *lockRig) dbsize(t *testing.T) int64 {
	t.Helper()

	size, err := r.client.Do(t.Context(), r.client.B().Dbsize().Build()).AsInt64()
	require.NoError(t, err)

	return size
}

// TestDocker_importLockLife: on a real server the lock of an import lives one minute at most, right after it is taken
// and after every batch, while the temporary key keeps its hour; a long import never loses it.
func TestDocker_importLockLife(t *testing.T) {
	t.Parallel()

	rig := newLockRig(t)

	var locks, temps []int64

	look := func(int) {
		lock, err := rig.raw.PTTL(t.Context(), lockKey)
		require.NoError(t, err)

		tmp, err := rig.raw.PTTL(t.Context(), tmpKey)
		require.NoError(t, err)

		locks, temps = append(locks, lock), append(temps, tmp)
	}

	reader, err := segmentadmin.NewReader(&genSource{n: 300, onLine: look}, segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	rep, err := segmentadmin.Import(
		t.Context(),
		rig.store,
		vipTarget(),
		reader,
		&segmentadmin.ImportOptions{
			Token:       runToken,
			BatchSize:   10,
			TempTTL:     time.Hour,
			AfterLock:   nil,
			Fingerprint: "",
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.NoError(t, err)
	assert.EqualValues(t, 300, rep.Added)
	assert.False(t, rep.LockLeft)

	require.NotEmpty(t, locks)

	for i, lock := range locks {
		assert.Positive(t, lock, "the lock is held at look %d", i)
		assert.LessOrEqual(t, lock, minuteMS, "the lock never lives longer than a minute (look %d)", i)
	}

	// the batch size is 10: the key is created when the first batch is sent, which happens as line 11 starts
	const firstBatch = 10

	require.Greater(t, len(temps), firstBatch)

	for i, tmp := range temps[:firstBatch] {
		assert.EqualValues(t, segmentadmin.TTLMissing, tmp, "no temporary key before the first batch (look %d)", i)
	}

	for i, tmp := range temps[firstBatch:] {
		assert.Positive(t, tmp, "the temporary key has an expiry (look %d; PTTL is -1 without one)", i+firstBatch)
		assert.Greater(t, tmp, minuteMS, "the temporary key keeps its own, longer, ttl (look %d)", i+firstBatch)
		assert.LessOrEqual(t, tmp, time.Hour.Milliseconds(), "the ttl of the temporary key is the one that was asked")
	}
}

// TestDocker_importDeadRun: a run that died with the lock leaves it for its LockTTL; the next import is refused while
// it lives and runs when the server has removed it.
func TestDocker_importDeadRun(t *testing.T) {
	t.Parallel()

	rig := newLockRig(t)

	held, err := rig.store.Lock(t.Context(), lockKey, otherToken, time.Second) // the dead run's lock
	require.NoError(t, err)
	require.True(t, held)

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		rig.store,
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
	require.ErrorIs(t, err, segmentadmin.ErrImportRunning)

	require.Eventually(t, func() bool {
		left, pttlErr := rig.raw.PTTL(t.Context(), lockKey)

		return pttlErr == nil && left == segmentadmin.TTLMissing
	}, dockerBound, dockerTick, "the server removes the lock by its ttl")

	reader, err = segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		rig.store,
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
}

// TestDocker_importsAtOnce: while one import holds the lock a second one is refused.
func TestDocker_importsAtOnce(t *testing.T) {
	t.Parallel()

	rig := newLockRig(t)

	held, err := rig.store.Lock(t.Context(), lockKey, otherToken, segmentadmin.DefaultLockTTL)
	require.NoError(t, err)
	require.True(t, held)

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		rig.store,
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
	require.ErrorIs(t, err, segmentadmin.ErrImportRunning)

	left, err := rig.raw.PTTL(t.Context(), lockKey)
	require.NoError(t, err)
	assert.LessOrEqual(t, left, minuteMS)
}

// TestDocker_importReadOnly: against a replica the import fails with the typed error, and the server holds exactly
// what it held before.
func TestDocker_importReadOnly(t *testing.T) {
	t.Parallel()

	rig := newLockRig(t)

	require.NoError(t, rig.client.Do(t.Context(), rig.client.B().Sadd().Key(liveKey).Member("x").Build()).Error())
	require.NoError(t, rig.client.Do(t.Context(),
		rig.client.B().Replicaof().Host("127.0.0.1").Port(1).Build()).Error())

	before := rig.dbsize(t)

	reader, err := segmentadmin.NewReader(strings.NewReader("a\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	rep, err := segmentadmin.Import(
		t.Context(),
		rig.store,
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
	assert.False(t, rep.CleanupFailed)
	assert.False(t, rep.LockLeft)
	assert.Equal(t, before, rig.dbsize(t), "nothing was written")

	_, err = rig.store.Lock(t.Context(), lockKey, runToken, time.Minute)
	require.ErrorIs(t, err, segmentadmin.ErrReadOnly)
}

// TestDocker_importSlowInputKeepsTheLock: the lock lives one second and the input blocks for three of its lives: the
// keeper renews it, a second import is refused while the first waits, and the first swaps. The time that passes is the
// time of the renewals: the test follows seven of them (a third of a second apart), it does not sleep.
func TestDocker_importSlowInputKeepsTheLock(t *testing.T) {
	t.Parallel()

	rig := newLockRig(t)
	spy := &renewSpy{Store: rig.store, renewed: make(chan struct{}, 64)}
	src := &blockedSource{gate: make(chan struct{})}
	release := sync.OnceFunc(func() { close(src.gate) })

	t.Cleanup(release) // the blocked source ends whatever happens below

	type result struct {
		rep *segmentadmin.Report
		err error
	}

	out := make(chan result, 1)

	go func() {
		rep, err := segmentadmin.Import(
			t.Context(),
			spy,
			vipTarget(),
			src,
			&segmentadmin.ImportOptions{
				Token:       runToken,
				LockTTL:     time.Second,
				AfterLock:   nil,
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			},
		)
		out <- result{rep, err}
	}()

	for range 7 {
		select {
		case <-spy.renewed:
		case got := <-out: // the run ended before seven renewals: the lock was lost, or the run failed
			require.NoError(t, got.err, "the run ended after %d renewals", got.rep.Renewed)
			require.FailNow(t, "the run ended before the source was released")
		}
	}

	reader, err := segmentadmin.NewReader(strings.NewReader("x\n"), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	_, err = segmentadmin.Import(
		t.Context(),
		rig.store,
		vipTarget(),
		reader,
		&segmentadmin.ImportOptions{
			Token:       otherToken,
			LockTTL:     time.Second,
			AfterLock:   nil,
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		},
	)
	require.ErrorIs(t, err, segmentadmin.ErrImportRunning)

	release()

	got := <-out

	require.NoError(t, got.err)
	assert.True(t, got.rep.Swapped)
	assert.GreaterOrEqual(t, got.rep.Renewed, int64(7))

	members, err := rig.client.Do(t.Context(), rig.client.B().Smembers().Key(liveKey).Build()).AsStrSlice()
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, members)
}
