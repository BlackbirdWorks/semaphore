//go:build docker

package segmentadmin_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	prefixOld  = "old"
	prefixNew  = "new"
	e2eIDs     = 200_000
	e2eReaders = 4
	maxStall   = 2 * time.Second
	segEnc     = "semaphore:segment:{enc}"
	segSwap    = "semaphore:segment:{swap}"
	segCut     = "semaphore:segment:{cut}"
	segEdit    = "semaphore:segment:{edit}"
	segFP      = "semaphore:segment:{fp}"
	segFlags   = "semaphore:segment:flags:"
)

func e2eSegments() map[string]string {
	return map[string]string{
		"rows":  segRows,
		"enc":   segEnc,
		"swap":  segSwap,
		"cut":   segCut,
		"edit":  segEdit,
		"fp":    segFP,
		"flags": segFlags,
	}
}

func e2eTarget(key string, layout redissegment.Layout) *segmentadmin.Target {
	return &segmentadmin.Target{
		Key: key, Layout: layout, VersionKey: versionKeyOf(key), Normalize: resolver.NormalizeTrimLower,
	}
}

// firstError keeps the first error that a goroutine meets, for the test goroutine to assert.
type firstError struct {
	err error
	mu  sync.Mutex
}

func (f *firstError) set(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err == nil {
		f.err = err
	}
}

func (f *firstError) get() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.err
}

func TestE2E(t *testing.T) {
	t.Parallel()

	for _, maker := range makers() {
		t.Run(maker.name, func(t *testing.T) {
			t.Parallel()

			srv := maker.start(t)
			back := maker.build(t, srv, e2eSegments(), nil)

			require.Eventually(t, func() bool { return back.store.Ping(t.Context()) == nil }, 30*time.Second,
				100*time.Millisecond, "the store does not answer")

			t.Run("the contract of the store", func(t *testing.T) {
				t.Parallel()
				e2eContract(t, back)
			})
			t.Run("the relay finds what was imported, byte for byte", func(t *testing.T) {
				t.Parallel()
				e2eEncoding(t, back)
			})
			t.Run("readers see the old set or the new set, never a part", func(t *testing.T) {
				t.Parallel()
				e2eAtomic(t, back)
			})
			t.Run("an interrupted import leaves the live set", func(t *testing.T) {
				t.Parallel()
				e2eInterrupted(t, back)
			})
			t.Run("the lock and the conditional swap", func(t *testing.T) {
				t.Parallel()
				e2eProtocol(t, back)
			})
			t.Run("the fingerprint of the source is recorded with the swap", func(t *testing.T) {
				t.Parallel()
				e2eFingerprint(t, back)
			})
			t.Run("stat counts both layouts", func(t *testing.T) {
				t.Parallel()
				e2eStat(t, back)
			})
			t.Run("a prefix with glob characters counts its own keys only", func(t *testing.T) {
				t.Parallel()
				e2eGlob(t, back)
			})
		})
	}
}

// e2eFingerprint checks that the swap records the fingerprint of its input in the slot of the set (a cluster refuses a
// script whose keys are in two), replaces it with the next one, and that an input without one removes it. The empty
// import is its own path in the script, and so is the answer to a swap that was applied already: each records, or
// leaves the record, as the normal swap does.
func e2eFingerprint(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	target := e2eTarget(segFP, redissegment.LayoutSet)
	source := segFP + ":import:source"

	recorded := func(want string) {
		t.Helper()

		got, found, err := back.store.Value(ctx, source)
		require.NoError(t, err)
		assert.Equal(t, want != "", found)
		assert.Equal(t, want, got)
	}

	for _, step := range []struct {
		fingerprint string
		ids         []string
		allowEmpty  bool
	}{
		{fingerprint: "sha256:one", ids: []string{"a", "b"}},
		{fingerprint: "sha256:two", ids: []string{"a", "b"}},
		{fingerprint: "sha256:empty", allowEmpty: true},
		{fingerprint: "", ids: []string{"a", "b"}},
	} {
		_, err := segmentadmin.Import(ctx, back.store, target, segmentadmin.NewSliceSource(step.ids),
			&segmentadmin.ImportOptions{
				Fingerprint: step.fingerprint,
				AllowEmpty:  step.allowEmpty,
				AfterLock:   nil,
				Token:       "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				Held:        false,
				DryRun:      false,
			})
		require.NoError(t, err)

		recorded(step.fingerprint)

		if step.allowEmpty {
			card, cardErr := back.store.SCard(ctx, segFP)
			require.NoError(t, cardErr)
			assert.Zero(t, card, "the empty import removed the set")
		}
	}

	// the swap sent again (its reply was lost) is answered "already swapped" and does not touch the record
	token := testsecret.Decode("ZnAtdG9rZW4=")

	keys, err := segmentadmin.ImportKeys(segFP, token)
	require.NoError(t, err)

	held, err := back.store.Lock(ctx, keys.Lock, token, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	added, staged, err := back.store.StageAdd(ctx, &segmentadmin.Stage{
		Lock: keys.Lock, Tmp: keys.Tmp, Token: token, Members: []string{"x"},
		TTL: time.Minute, LockTTL: time.Minute, First: true,
	})
	require.NoError(t, err)
	require.Equal(t, segmentadmin.Staged, staged)

	commit := &segmentadmin.Commit{
		Lock: keys.Lock, Tmp: keys.Tmp, Live: segFP, Old: keys.Old, Committed: keys.Committed, Source: keys.Source,
		Token: token, Want: added, OldTTL: time.Minute, Fingerprint: "sha256:first",
	}

	result, _, err := back.store.Commit(ctx, commit)
	require.NoError(t, err)
	assert.Equal(t, segmentadmin.Committed, result)
	recorded("sha256:first")

	commit.Fingerprint = "sha256:second"

	result, _, err = back.store.Commit(ctx, commit)
	require.NoError(t, err)
	assert.Equal(t, segmentadmin.AlreadyCommitted, result)
	recorded("sha256:first")

	require.NoError(t, back.store.Unlock(ctx, keys.Lock, keys.Last, keys.Committed, token))
}

func e2eEncoding(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	target := e2eTarget(segEnc, redissegment.LayoutSet)

	rep, err := segmentadmin.Import(ctx, back.store, target,
		newReader(t, stringsReader("\ufeff  Alice@Example.COM \nBOB\nÜnï\nbob\n\n")), &segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
	require.NoError(t, err)
	assert.Equal(t, int64(5), rep.Read)
	assert.Equal(t, int64(3), rep.Added)
	assert.Equal(t, int64(1), rep.Duplicates)
	assert.Equal(t, segmentadmin.Rejections{Empty: 1}, rep.Rejected)

	got, err := states(ctx, back.provider, "enc", "alice@example.com", " BOB ", "ÜNï ", "carol")
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.Member, segment.NotMember}, got)

	raw, err := states(ctx, back.relay, "enc", "alice@example.com", "bob", "ünï", "  Alice@Example.COM ")
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.Member, segment.NotMember}, raw,
		"the store holds the normalised ids, as the lookup of the relay asks for them")

	stat, err := segmentadmin.Stat(ctx, back.store, target, 0)
	require.NoError(t, err)
	assert.Equal(t, segmentadmin.Stats{Exists: true, Count: 3, Version: rep.Version, HasVersion: true}, *stat)

	left, _, countErr := back.store.CountKeys(ctx, segEnc+":import:", 10)
	require.NoError(t, countErr)
	assert.Zero(t, left, "no key of the run (lock, temporary keys) is left")
}

// pingUntil pings the store until stop is closed or a ping fails, and records the longest wait of a ping.
func pingUntil(
	ctx context.Context, admin segmentadmin.Store, stop <-chan struct{},
	pings, slowest *atomic.Int64, failed *firstError,
) {
	for {
		select {
		case <-stop:
			return
		default:
		}

		begin := time.Now()

		pingErr := admin.Ping(ctx)
		if pingErr != nil {
			failed.set(pingErr)

			return
		}

		pings.Add(1)

		if took := time.Since(begin).Nanoseconds(); took > slowest.Load() {
			slowest.Store(took)
		}
	}
}

// e2eAtomic replaces a set of e2eIDs ids by another while readers ask for ids of both, and a pinger measures the
// longest wait of a command.
func e2eAtomic(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	target := e2eTarget(segSwap, redissegment.LayoutSet)

	_, err := segmentadmin.Import(ctx, back.store, target, newReader(t, &idSource{prefix: prefixOld, n: e2eIDs}),
		&segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
	require.NoError(t, err)

	probe := []string{"old-0", "old-1", "old-99999", "old-199999", "new-0", "new-1", "new-99999", "new-199999"}
	allOld := []segment.State{
		segment.Member, segment.Member, segment.Member, segment.Member,
		segment.NotMember, segment.NotMember, segment.NotMember, segment.NotMember,
	}
	allNew := []segment.State{
		segment.NotMember, segment.NotMember, segment.NotMember, segment.NotMember,
		segment.Member, segment.Member, segment.Member, segment.Member,
	}

	var (
		stop, wg     = make(chan struct{}), sync.WaitGroup{}
		reads, mixed atomic.Int64
		slowest      atomic.Int64
		pings        atomic.Int64
		failed       firstError
	)

	for range e2eReaders {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				got, readErr := states(ctx, back.relay, "swap", probe...)
				if readErr != nil {
					failed.set(readErr)

					return
				}

				reads.Add(1)

				if !assert.ObjectsAreEqual(allOld, got) && !assert.ObjectsAreEqual(allNew, got) {
					mixed.Add(1)
				}
			}
		})
	}

	wg.Go(func() { pingUntil(ctx, back.store, stop, &pings, &slowest, &failed) })

	rep, err := segmentadmin.Import(ctx, back.store, target, newReader(t, &idSource{prefix: prefixNew, n: e2eIDs}),
		&segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})

	close(stop)
	wg.Wait()

	require.NoError(t, err)
	require.NoError(t, failed.get(), "a reader or the pinger failed")
	assert.Equal(t, int64(e2eIDs), rep.Added)
	assert.Positive(t, reads.Load(), "the readers ran")
	assert.Positive(t, pings.Load(), "the pinger ran")
	assert.Zero(t, mixed.Load(), "a read saw a part of a set")
	assert.Less(t, time.Duration(slowest.Load()), maxStall, "a command waited for the import")

	got, err := states(ctx, back.relay, "swap", probe...)
	require.NoError(t, err)
	assert.Equal(t, allNew, got)

	stat, err := segmentadmin.Stat(ctx, back.store, target, 0)
	require.NoError(t, err)
	assert.Equal(t, int64(e2eIDs), stat.Count)
	assert.Zero(t, stat.TTL, "the live set does not inherit the expiry of the temporary key")
}

func e2eInterrupted(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	target := e2eTarget(segCut, redissegment.LayoutSet)

	_, err := segmentadmin.Import(ctx, back.store, target, newReader(t, &idSource{prefix: prefixOld, n: 1000}),
		&segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
	require.NoError(t, err)

	cutCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	src := &idSource{prefix: prefixNew, n: e2eIDs, onLine: func(line int) {
		if line == e2eIDs/2 {
			cancel()
		}
	}}

	rep, err := segmentadmin.Import(cutCtx, back.store, target, newReader(t, src), &segmentadmin.ImportOptions{
		AfterLock:   nil,
		Token:       "",
		Fingerprint: "",
		BatchSize:   0,
		TempTTL:     0,
		LockTTL:     0,
		AllowEmpty:  false,
		Held:        false,
		DryRun:      false,
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, rep.Swapped)

	stat, err := segmentadmin.Stat(ctx, back.store, target, 0)
	require.NoError(t, err)
	assert.Equal(t, int64(1000), stat.Count, "the live set is untouched")

	got, err := states(ctx, back.relay, "cut", "old-0", "old-999", "new-0")
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.NotMember}, got)

	exists, _, err := back.store.KeyTTL(ctx, segCut+":import:new")
	require.NoError(t, err)
	assert.False(t, exists, "the temporary key is removed")
}

func e2eStat(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	set := e2eTarget(segEdit, redissegment.LayoutSet)
	keys := e2eTarget(segFlags, redissegment.LayoutKeys)

	_, err := back.seed(ctx, set.Key, []string{"ann", "ben"}, 0)
	require.NoError(t, err)

	_, err = back.store.SetKeys(ctx, []string{segFlags + "ann", segFlags + "ben"})
	require.NoError(t, err)

	for _, target := range []*segmentadmin.Target{set, keys} {
		stat, statErr := segmentadmin.Stat(ctx, back.store, target, 100)
		require.NoError(t, statErr)
		assert.Equal(t, int64(2), stat.Count)
		assert.True(t, stat.Exists)
	}

	_, err = back.unseed(ctx, set.Key, []string{"ann"})
	require.NoError(t, err)

	_, _, err = back.store.Unlink(ctx, segFlags+"ann")
	require.NoError(t, err)

	for _, target := range []*segmentadmin.Target{set, keys} {
		stat, statErr := segmentadmin.Stat(ctx, back.store, target, 1)
		require.NoError(t, statErr)
		assert.Equal(t, int64(1), stat.Count)
	}
}

// e2eGlob: the keys of a segment of the keys layout are found by a SCAN with the key as a prefix, and a name holds the
// characters of a pattern (`*`, `?`, `[`, `]`, `\`) or of a hash tag (`{`, `}`): the segment `a*` has the keys that
// start with `a*`, not the keys of `ab` (and so for the other pairs), and removing the keys of one leaves the other
// whole.
func e2eGlob(t *testing.T, back *backend) {
	t.Helper()

	const root = "semaphore:segment:glob:"

	tests := []struct{ name, own, sibling string }{
		{name: "star", own: root + "star:a*", sibling: root + "star:ab"},
		{name: "question mark", own: root + "ques:a?", sibling: root + "ques:ab"},
		{name: "class", own: root + "class:a[bc]", sibling: root + "class:ab"},
		{name: "range", own: root + "range:a[a-z]", sibling: root + "range:ab"},
		{name: "closing bracket", own: root + "close:a]", sibling: root + "close:ab"},
		{name: "backslash", own: root + "back:a\\", sibling: root + "back:a*"},
		{name: "everything", own: root + "all:*", sibling: root + "all:ab"},
		{name: "hash tag", own: root + "tag:{a}", sibling: root + "tag:{b}"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			own, sibling := e2eTarget(tt.own, redissegment.LayoutKeys), e2eTarget(tt.sibling, redissegment.LayoutKeys)

			_, err := back.store.SetKeys(ctx, []string{tt.own + "x", tt.own + "y", tt.sibling + "x"})
			require.NoError(t, err)

			counts := func(target *segmentadmin.Target) int64 {
				stat, statErr := segmentadmin.Stat(ctx, back.store, target, 100)
				require.NoError(t, statErr)

				return stat.Count
			}

			assert.Equal(t, int64(2), counts(own), "the keys of the segment")
			assert.Equal(t, int64(1), counts(sibling), "the keys of the sibling")

			_, _, err = back.store.Unlink(ctx, tt.own+"x")
			require.NoError(t, err)
			assert.Equal(t, int64(1), counts(own))
			assert.Equal(t, int64(1), counts(sibling), "removing a key of one leaves the other")
		})
	}
}

const (
	segRows   = "semaphore:segment:{rows}"
	rowsLock  = segRows + ":import:lock"
	rowsLast  = segRows + ":import:last"
	rowsDone  = segRows + ":import:committed"
	rowsTheir = memberTheirs
)

// importRows imports size rows with a batch of one and the token of the protocol; onLine runs for each line read.
func importRows(
	t *testing.T, admin segmentadmin.Store, target *segmentadmin.Target, onLine func(line int), size int,
	opts *segmentadmin.ImportOptions,
) error {
	t.Helper()

	own := *opts
	own.Token = rowsToken()
	own.BatchSize = 1

	_, err := segmentadmin.Import(
		t.Context(),
		admin,
		target,
		newReader(t, &idSource{prefix: "row", n: size, onLine: onLine}),
		&own,
	)
	if err != nil {
		return fmt.Errorf("import: %w", err)
	}

	return nil
}

// e2eProtocol runs the rows of the protocol on the real store: the live set is never touched unless the swap condition
// holds, and a run never removes the keys or the lock of another run.
func e2eProtocol(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	target := e2eTarget(segRows, redissegment.LayoutSet)

	seed := func(t *testing.T) {
		t.Helper()

		_, _, err := back.store.Unlink(ctx, segRows, rowsLock, rowsLast, rowsDone, rowsTmp(), rowsOld())
		require.NoError(t, err)

		_, err = back.seed(ctx, segRows, []string{"x", "y"}, 0)
		require.NoError(t, err)
	}

	liveIntact := func(t *testing.T) {
		t.Helper()

		card, err := back.store.SCard(ctx, segRows)
		require.NoError(t, err)
		assert.Equal(t, int64(2), card, "the live set is untouched")

		exists, _, err := back.store.KeyTTL(ctx, rowsOld())
		require.NoError(t, err)
		assert.False(t, exists, "the live set was never moved away")
	}

	run := func(onLine func(line int), size int, opts *segmentadmin.ImportOptions) error {
		return importRows(t, back.store, target, onLine, size, opts)
	}

	t.Run("a temporary key that expires between batches is not swapped in", func(t *testing.T) {
		seed(t)

		err := run(func(line int) {
			if line == 3 {
				_, _, _ = back.store.Unlink(ctx, rowsTmp())
			}
		}, 5, &segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
		require.ErrorIs(t, err, segmentadmin.ErrTempGone, "a batch after the first never recreates the key")
		liveIntact(t)
	})

	t.Run("a temporary key that lost members is not swapped in", func(t *testing.T) {
		seed(t)

		err := run(func(line int) {
			if line == 6 {
				_, _ = back.unseed(ctx, rowsTmp(), []string{"row-0"})
			}
		}, 5, &segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
		require.ErrorIs(t, err, segmentadmin.ErrIncomplete)
		liveIntact(t)
	})

	t.Run("a temporary key deleted before the swap is not swapped in", func(t *testing.T) {
		seed(t)

		err := run(func(line int) {
			if line == 6 {
				_, _, _ = back.store.Unlink(ctx, rowsTmp())
			}
		}, 5, &segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
		require.ErrorIs(t, err, segmentadmin.ErrTempGone)
		liveIntact(t)
	})

	t.Run("a run that lost its lock does not swap and leaves the other run's keys", func(t *testing.T) {
		seed(t)

		_, err := back.seed(ctx, segRows+":import:"+rowsTheir+":new", []string{memberTheirs}, time.Hour)
		require.NoError(t, err)

		err = run(func(line int) {
			if line == 3 {
				_ = back.store.SetValue(ctx, rowsLock, rowsTheir)
			}
		}, 5, &segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
		require.ErrorIs(t, err, segmentadmin.ErrLockLost)
		liveIntact(t)

		holder, _, err := back.store.Value(ctx, rowsLock)
		require.NoError(t, err)
		assert.Equal(t, rowsTheir, holder, "the lock of the other run is not released")

		card, err := back.store.SCard(ctx, segRows+":import:"+rowsTheir+":new")
		require.NoError(t, err)
		assert.Equal(t, int64(1), card, "the temporary key of the other run is not removed")
	})

	t.Run("a lock taken over just before the swap is not swapped over", func(t *testing.T) {
		seed(t)

		err := run(func(line int) {
			if line == 6 {
				_ = back.store.SetValue(ctx, rowsLock, rowsTheir)
			}
		}, 5, &segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		})
		require.ErrorIs(t, err, segmentadmin.ErrLockLost)
		liveIntact(t)
	})

	t.Run("two imports at once: one wins, the other fails at once", func(t *testing.T) {
		seed(t)

		started, release := make(chan struct{}), make(chan struct{})
		winner := make(chan error, 1)

		var releaseOnce sync.Once

		releaseWinner := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseWinner) // the winner is never left blocked, whatever the assertions find

		go func() {
			winner <- run(func(line int) {
				if line == 1 {
					close(started)
					<-release
				}
			}, 3, &segmentadmin.ImportOptions{
				AfterLock:   nil,
				Token:       "",
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			})
		}()

		<-started

		_, err := segmentadmin.Import(ctx, back.store, target, newReader(t, stringsReader("loser\n")),
			&segmentadmin.ImportOptions{
				Token:       "second",
				AfterLock:   nil,
				Fingerprint: "",
				BatchSize:   0,
				TempTTL:     0,
				LockTTL:     0,
				AllowEmpty:  false,
				Held:        false,
				DryRun:      false,
			})
		require.ErrorIs(t, err, segmentadmin.ErrImportRunning)
		releaseWinner()
		require.NoError(t, <-winner)

		got, err := states(ctx, back.relay, "rows", "row-0", "row-1", "row-2", "x", "loser")
		require.NoError(t, err)
		assert.Equal(t, []segment.State{
			segment.Member, segment.Member, segment.Member, segment.NotMember, segment.NotMember,
		}, got, "the set is exactly the input of the winner")
	})

	t.Run("the temporary key that a dead run recorded is removed by the next run", func(t *testing.T) {
		seed(t)

		dead := segRows + ":import:dead:new"
		_, err := back.seed(ctx, dead, []string{memberJunk}, time.Hour)
		require.NoError(t, err)
		require.NoError(t, back.store.SetValue(ctx, rowsLast, dead))

		require.NoError(t, run(nil, 2, &segmentadmin.ImportOptions{
			AfterLock:   nil,
			Token:       "",
			Fingerprint: "",
			BatchSize:   0,
			TempTTL:     0,
			LockTTL:     0,
			AllowEmpty:  false,
			Held:        false,
			DryRun:      false,
		}))

		exists, _, err := back.store.KeyTTL(ctx, dead)
		require.NoError(t, err)
		assert.False(t, exists)
	})
}

// writerLine is the writer line of the documentation: the user that every path below runs as.
func writerLine(t *testing.T) []string {
	t.Helper()

	page, err := os.ReadFile("../../../../docs/tooling/segment.md")
	require.NoError(t, err)

	var line string

	for text := range strings.SplitSeq(string(page), "\n") {
		if strings.HasPrefix(text, "ACL SETUSER segwriter ") {
			line = text
		}
	}

	require.NotEmpty(t, line, "the documentation has a writer line")

	guide, err := os.ReadFile("../../../../docs/userguide/tooling/segment.md")
	require.NoError(t, err)
	assert.Contains(t, string(guide), line+"\n", "the user guide shows the same line")

	return strings.Fields(line)
}

// writerPassword is the password of the users of the test, decoded here so that no password is a literal.
func writerPassword(t *testing.T) string {
	t.Helper()

	raw, err := base64.StdEncoding.DecodeString("d3JpdGVyLXRlc3QtdmFsdWU=")
	require.NoError(t, err)

	return string(raw)
}

const (
	sdkEdit  = "edit"
	sdkFlags = "flags"
	sdkSwap  = "lookup"
)

// sdkDefinitions are the segments of the SDK paths: a snapshot set with a version key, a lookup set with one, and a
// lookup segment of the keys layout.
func sdkDefinitions() []segments.Definition {
	return []segments.Definition{
		{Name: sdkEdit, Key: segEdit, Mode: segments.ModeSnapshot, VersionKey: versionKeyOf(segEdit)},
		{Name: sdkSwap, Key: segSwap, Mode: segments.ModeLookup, VersionKey: versionKeyOf(segSwap)},
		{Name: sdkFlags, Key: segFlags, Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
	}
}

// writerPaths runs every path of the tools as the user of the backend and returns the first failure: the import of the
// admin store, and, on a store that the SDK was verified on, the SDK writer that the command line uses (a
// diff in place and by swap, an applied diff, an add, a remove, a dry run, a bump, a record, the metadata read, and a
// keys layout).
func writerPaths(ctx context.Context, back *backend) error {
	set := e2eTarget(segEdit, redissegment.LayoutSet)
	keys := e2eTarget(segFlags, redissegment.LayoutKeys)

	steps := []func() error{
		func() error {
			_, err := segmentadmin.Import(ctx, back.store, set, mustReader(&idSource{prefix: "w", n: 3000}),
				&segmentadmin.ImportOptions{
					AfterLock:   nil,
					Token:       "",
					Fingerprint: "",
					BatchSize:   0,
					TempTTL:     0,
					LockTTL:     0,
					AllowEmpty:  false,
					Held:        false,
					DryRun:      false,
				})

			return wrapStep("import", err)
		},
		func() error {
			_, err := segmentadmin.Import(ctx, back.store, set, mustReader(&idSource{prefix: "v", n: 10}),
				&segmentadmin.ImportOptions{
					AfterLock:   nil,
					Token:       "",
					Fingerprint: "",
					BatchSize:   0,
					TempTTL:     0,
					LockTTL:     0,
					AllowEmpty:  false,
					Held:        false,
					DryRun:      false,
				})

			return wrapStep("import", err)
		},
	}

	for _, target := range []*segmentadmin.Target{set, keys} {
		steps = append(steps, func() error {
			_, err := segmentadmin.Stat(ctx, back.store, target, 100)

			return wrapStep("stat", err)
		})
	}

	steps = append(
		steps,
		func() error { return back.store.Ping(ctx) },
		func() error { return fingerprintPath(ctx, back, set) },
	)

	if !back.cluster {
		// the damage is written through a command on one node: a single node only (a cluster has no one node to ask)
		steps = append(steps, func() error { return damagedVersionPath(ctx, back, set) })
	}

	steps = append(steps, sdkPaths(ctx, back.sdk)...)

	for i, step := range steps {
		err := step()
		if err != nil {
			return fmt.Errorf("step %d: %w", i, err)
		}
	}

	return nil
}

// fingerprintPath is what a sync round of the CLI sends for the fingerprint of a source: it reads the metadata hash
// (the version and the pending mark), writes the fingerprint with that version, and reads it back.
func fingerprintPath(ctx context.Context, back *backend, target *segmentadmin.Target) error {
	keys, err := segmentadmin.ImportKeys(target.Key, "")
	if err != nil {
		return wrapStep("fingerprint", err)
	}

	meta := target.Key + ":fp-meta"

	_, err = back.store.WriteMeta(
		ctx,
		admintest.Unguarded(), meta,
		&segmentadmin.MetaWrite{
			UpdatedAt: "2026-01-01T00:00:00Z",
			Layout:    string(redissegment.LayoutSet),
			Mode:      sdkSwap,
		},
	)
	if err != nil {
		return wrapStep("fingerprint meta", err)
	}

	_, _, err = back.store.Fields(ctx, meta)
	if err != nil {
		return wrapStep("fingerprint read", err)
	}

	err = back.store.SetValue(ctx, keys.Source, segmentadmin.FingerprintStamp("epoch-a", 1, "fp"))
	if err != nil {
		return wrapStep("fingerprint write", err)
	}

	_, _, err = back.store.Value(ctx, keys.Source)

	return wrapStep("fingerprint value", err)
}

// damagedVersionPath is the repair of a metadata record whose version is not a number: the next write of the record
// counts from one again, with the commands of the writer line only.
func damagedVersionPath(ctx context.Context, back *backend, target *segmentadmin.Target) error {
	meta := target.Key + ":dmg-meta"

	err := back.admin(ctx, "HSET", meta, "version", "damaged")
	if err != nil {
		return wrapStep("damage", err)
	}

	version, err := back.store.WriteMeta(
		ctx,
		admintest.Unguarded(), meta,
		&segmentadmin.MetaWrite{
			UpdatedAt: "2026-01-01T00:00:00Z",
			Layout:    string(redissegment.LayoutSet),
			Mode:      sdkSwap,
		},
	)
	if err != nil {
		return wrapStep("repair", err)
	}

	if version != 1 {
		return fmt.Errorf("repair: version %d, want 1: %w", version, errBadRepair)
	}

	return nil
}

var errBadRepair = errors.New("the damaged version was not repaired")

// markUnderLock sets a pending mark under the token of a lock that the caller holds, as the import of the CLI does.
func markUnderLock(
	ctx context.Context, backend segments.Store, writer *segments.Writer, name string,
) (segmentpending.Mark, error) {
	const owner = "e2e-mark-owner"

	ref := &store.Ref{Name: name, Layout: store.LayoutSet}

	for _, def := range sdkDefinitions() {
		if def.Name == name {
			ref.Key = def.Key

			if def.Layout != "" {
				ref.Layout = def.Layout
			}
		}
	}

	held, err := backend.Lock(ctx, ref, owner, time.Minute)
	if err != nil || !held {
		return segmentpending.Mark{}, fmt.Errorf("take the lock: held=%t: %w", held, err)
	}

	defer func() { _ = backend.Unlock(ctx, ref, owner) }()

	mark, err := segmentpending.MarkPending(ctx, writer, name, owner)
	if err != nil {
		return mark, fmt.Errorf("mark: %w", err)
	}

	return mark, nil
}

// sdkPaths are the calls of the SDK writer.
func sdkPaths(ctx context.Context, backend segments.Store) []func() error {
	writer, err := segments.New(backend, sdkDefinitions())
	if err != nil {
		return []func() error{func() error { return wrapStep("writer", err) }}
	}

	list := func(prefix string, n int) iter.Seq2[string, error] {
		ids := make([]string, n)
		for i := range ids {
			ids[i] = prefix + strconv.Itoa(i)
		}

		return func(yield func(string, error) bool) {
			for _, id := range ids {
				if !yield(id, nil) {
					return
				}
			}
		}
	}

	call := func(do func() (*segments.Report, error)) func() error {
		return func() error {
			_, callErr := do()

			return callErr
		}
	}

	var steps []func() error

	for _, name := range []string{sdkEdit, "lookup", sdkFlags} {
		steps = append(steps,
			call(func() (*segments.Report, error) { return writer.SetFrom(ctx, name, list("s", 40)) }),
			call(func() (*segments.Report, error) { return writer.SetFrom(ctx, name, list("s", 38)) }),
			call(func() (*segments.Report, error) { return writer.SetFrom(ctx, name, list("t", 50)) }),
			call(func() (*segments.Report, error) { return writer.SetFrom(ctx, name, list("t", 50)) }),
			call(func() (*segments.Report, error) {
				return writer.SetFrom(ctx, name, list("u", 5), segments.WithDryRun())
			}),
			call(func() (*segments.Report, error) { return writer.AddFrom(ctx, name, list("a", 5)) }),
			call(func() (*segments.Report, error) { return writer.RemoveFrom(ctx, name, list("a", 3)) }),
			call(func() (*segments.Report, error) {
				return writer.AddFrom(ctx, name, list("d", 4), segments.WithDryRun())
			}),
			call(func() (*segments.Report, error) {
				return writer.RemoveFrom(ctx, name, list("a", 1), segments.WithDryRun())
			}),
			func() error {
				diff, diffErr := writer.Diff(ctx, name, []string{"e0", "e1", "e2", "s0"})
				if diffErr != nil {
					return wrapStep("diff", diffErr)
				}

				_, applyErr := diff.Apply(ctx)

				return wrapStep("apply the diff", applyErr)
			},
			call(func() (*segments.Report, error) { return writer.Bump(ctx, name) }),
			call(func() (*segments.Report, error) {
				mark, markErr := markUnderLock(ctx, backend, writer, name)
				if markErr != nil {
					return nil, fmt.Errorf("mark: %w", markErr)
				}

				return segmentpending.Record(ctx, writer, name, mark)
			}),
			func() error {
				_, _, readErr := backend.Meta(ctx, redisproto.MetaKey("", name))

				return wrapStep("read the metadata", readErr)
			},
		)
	}

	return steps
}

// wrapStep names the step of a path in its error.
func wrapStep(step string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%s: %w", step, err)
}

func mustReader(src io.Reader) *segmentadmin.Reader {
	rd, err := segmentadmin.NewReader(src, segmentadmin.ReaderOptions{})
	if err != nil {
		panic(err)
	}

	return rd
}

// TestE2EWriterACL proves that the writer line of the documentation is enough and not more: a user made from that very
// line runs every path of the tools, on every store; and the same user without one data command fails a path. The
// commands of the connection itself (+ping, +hello, +client, and +cluster and +role of a cluster client) are not
// removed one by one: without them the client cannot connect.
func TestE2EWriterACL(t *testing.T) {
	t.Parallel()

	line := writerLine(t)
	password := writerPassword(t)
	connection := []string{"+ping", "+hello", "+client", "+cluster|slots", "+cluster|shards", "+role"}

	var commands []string

	for _, arg := range line {
		if strings.HasPrefix(arg, "+") && !slices.Contains(connection, arg) {
			commands = append(commands, arg)
		}
	}

	require.NotEmpty(t, commands)

	aclOf := func(user string, skip string) []string {
		args := slices.DeleteFunc(slices.Clone(line), func(arg string) bool { return arg == skip })
		args[2] = user

		for i, arg := range args {
			if strings.HasPrefix(arg, ">") {
				args[i] = ">" + password
			}
		}

		return args
	}

	for _, maker := range makers() {
		t.Run(maker.name, func(t *testing.T) {
			t.Parallel()

			srv := maker.start(t)
			admin := maker.build(t, srv, e2eSegments(), nil)
			require.NoError(t, admin.admin(t.Context(), aclOf("segwriter", "")...))

			back := maker.build(t, srv, e2eSegments(), &credentials{user: "segwriter", pass: password})
			require.NoError(t, writerPaths(t.Context(), back), "the user of the documented line does everything")

			for index, command := range commands {
				user := "segmin" + strconv.Itoa(index)
				require.NoError(t, admin.admin(t.Context(), aclOf(user, command)...))
				require.NoError(t, admin.admin(t.Context(), "FLUSHALL"))
				require.NoError(t, admin.admin(t.Context(), "SCRIPT", "FLUSH")) // a cached script needs no +eval

				limited := maker.build(t, srv, e2eSegments(), &credentials{user: user, pass: password})

				err := writerPaths(t.Context(), limited)
				if err == nil {
					assert.Contains(t, notNeeded(maker.name, srv), command, "%s is never needed", command)

					continue
				}

				assertRefused(t, command, err)
			}
		})
	}
}

// assertRefused: a path without a command of the line fails; the metadata script that lacks +hset or +hget is refused
// by the ACL, and that refusal has its class, also when a script of the stage, the lock or the swap meets it (see
// [TestE2EScriptRefusedByTheACL]).
func assertRefused(t *testing.T, command string, err error) {
	t.Helper()

	require.Error(t, err, "without %s", command)

	if slices.Contains([]string{"+hset", "+hget", "+persist", "+del"}, command) {
		assert.ErrorIs(t, err, segmentadmin.ErrNoPermission, "without %s", command)
		assert.NotErrorIs(t, err, segmentadmin.ErrTempGone, "without %s", command)
		assert.NotErrorIs(t, err, segmentadmin.ErrImportRunning, "without %s", command)
	}
}

// TestE2EScriptRefusedByTheACL: a command that the swap script calls and the ACL refuses is a permission error that
// names the command, not "the temporary key is gone" or "another import is running". The swap script of a user without
// +persist stops after the rename, and a user without +del stops at the record of the source: sending the swap again
// finds no temporary key, so a refusal is not sent again. The unlock script needs +del as well, so the lock stays, and
// the report of the run says why.
func TestE2EScriptRefusedByTheACL(t *testing.T) {
	t.Parallel()

	line := writerLine(t)
	password := writerPassword(t)

	aclOf := func(user, skip string) []string {
		args := slices.DeleteFunc(slices.Clone(line), func(arg string) bool { return arg == skip })
		args[2] = user

		for i, arg := range args {
			if strings.HasPrefix(arg, ">") {
				args[i] = ">" + password
			}
		}

		return args
	}

	tests := []struct {
		user    string
		command string
		want    string
		lockErr bool
	}{
		{user: "segnoperm", command: "+persist", want: "has no permissions to run the 'persist' command"},
		{user: "segnodel", command: "+del", want: "has no permissions to run the 'del' command", lockErr: true},
	}

	for _, maker := range makers() {
		t.Run(maker.name, func(t *testing.T) {
			t.Parallel()

			srv := maker.start(t)
			admin := maker.build(t, srv, e2eSegments(), nil)
			set := e2eTarget(segEdit, redissegment.LayoutSet)

			for _, tt := range tests {
				require.NoError(t, admin.admin(t.Context(), aclOf(tt.user, tt.command)...))
				require.NoError(t, admin.admin(t.Context(), "FLUSHALL"))

				back := maker.build(t, srv, e2eSegments(), &credentials{user: tt.user, pass: password})

				// a live segment that an earlier import (a user with every command) swapped in, without an expiry
				_, err := segmentadmin.Import(t.Context(), admin.store, set, mustReader(&idSource{prefix: "old", n: 5}),
					&segmentadmin.ImportOptions{
						AfterLock:   nil,
						Token:       "",
						Fingerprint: "",
						BatchSize:   0,
						TempTTL:     0,
						LockTTL:     0,
						AllowEmpty:  false,
						Held:        false,
						DryRun:      false,
					})
				require.NoError(t, err)

				rep, err := segmentadmin.Import(t.Context(), back.store, set, mustReader(&idSource{prefix: "w", n: 10}),
					&segmentadmin.ImportOptions{
						AfterLock:   nil,
						Token:       "",
						Fingerprint: "",
						BatchSize:   0,
						TempTTL:     0,
						LockTTL:     0,
						AllowEmpty:  false,
						Held:        false,
						DryRun:      false,
					})

				require.ErrorIs(t, err, segmentadmin.ErrNoPermission, "without %s", tt.command)
				require.NotErrorIs(t, err, segmentadmin.ErrTempGone, "without %s", tt.command)
				require.ErrorContains(t, err, tt.want)

				if tt.lockErr {
					assert.True(t, rep.LockLeft)
					require.ErrorIs(t, rep.LockLeftErr, segmentadmin.ErrNoPermission)
					require.ErrorContains(t, rep.LockLeftErr, tt.want)
				}

				// the refusal stops the script before the live key changes: the segment is the old one and never
				// expires (a PERSIST after the rename left the live key with the expiry of the staging key)
				exists, ttl, ttlErr := admin.store.KeyTTL(t.Context(), set.Key)
				require.NoError(t, ttlErr)
				assert.True(t, exists, "the live segment stays, without %s", tt.command)
				assert.Zero(t, ttl, "the live segment has no expiry, without %s", tt.command)

				card, cardErr := admin.store.SCard(t.Context(), set.Key)
				require.NoError(t, cardErr)
				assert.Equal(t, int64(5), card, "the live segment is the old one, without %s", tt.command)
			}
		})
	}
}

// notNeeded are the commands of the line that no path of this store needs: +script|load is what valkey-go sends to load
// a script on a single node, where go-redis sends EVAL again and a cluster client sends EVAL. The SDK paths run on a
// cluster too (the damaged-version path alone needs one node), so every other command of the writer line is needed
// there as well, +srem included: the apply script of the writer sends it.
func notNeeded(maker string, srv *segmenttest.Server) []string {
	if srv.Cluster || strings.HasPrefix(maker, "go-redis") {
		return []string{"+script|load"}
	}

	return nil
}

// e2eContract runs the cases that every store must pass (the ones of the unit tests, against the stub) on the real
// store, so that the real scripts answer them too.
func e2eContract(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	keys := []string{
		liveKey,
		tmpKey,
		oldKey,
		lockKey,
		lastKey,
		committedKey,
		versionKey,
		versionKey + "x",
		liveKey + ":import:dead:new",
		memberPrefix + "a",
		memberPrefix + "b",
		memberPrefix + "c",
	}

	for _, tt := range admintest.StoreCases() {
		_, _, err := back.store.Unlink(ctx, keys...)
		require.NoError(t, err)

		assert.Equal(t, tt.Want, tt.Run(ctx, t, admintest.NewSubject(back.store, back.seed, back.unseed)), tt.Name)
	}

	_, _, err := back.store.Unlink(ctx, keys...)
	require.NoError(t, err)
}

const lookupTimeout = 5 * time.Second

// backend is a store that the write side and the relay provider both reach, in the way that the relay does: a
// provider of the kind of the client, behind the resolver with the normalization of the segment.
type backend struct {
	store    segmentadmin.Store
	relay    segment.Provider
	provider *resolver.Resolver
	info     func(ctx context.Context, field string) (int64, error)
	// admin runs a command (ACL SETUSER ...) on every node of the store.
	admin func(ctx context.Context, args ...string) error
	// sdk is the store of the SDK writer over the same client library, on a cluster too.
	sdk segments.Store
	// seed and unseed put test data in a set through the client, as the store has no such write.
	seed   admintest.SeedFunc
	unseed admintest.UnseedFunc
	// cluster is true for a cluster: the one path that needs a single node (the damaged version) does not run.
	cluster bool
}

// credentials is the user that a backend connects as. Nil means the default user.
type credentials struct {
	user string
	pass string
}

type backendMaker struct {
	start func(tb testing.TB) *segmenttest.Server
	build func(tb testing.TB, srv *segmenttest.Server, segs map[string]string, as *credentials) *backend
	name  string
}

// providerSegments is the options of the segments in the provider of each client library. A key that ends with a
// colon is a prefix of member keys.
func providerSegments(
	keys map[string]string,
) (map[string]valkeysegment.SegmentOptions, map[string]redissegment.SegmentOptions) {
	valkeySegs := map[string]valkeysegment.SegmentOptions{}
	redisSegs := map[string]redissegment.SegmentOptions{}

	for name, key := range keys {
		layout := redissegment.LayoutSet
		if strings.HasSuffix(key, ":") {
			layout = redissegment.LayoutKeys
		}

		valkeySegs[name] = valkeysegment.SegmentOptions{Key: key, Layout: layout, VersionKey: versionKeyOf(key)}
		redisSegs[name] = redissegment.SegmentOptions{Key: key, Layout: layout, VersionKey: versionKeyOf(key)}
	}

	return valkeySegs, redisSegs
}

func wrap(tb testing.TB, inner segment.Provider) *resolver.Resolver {
	tb.Helper()

	res, err := resolver.New(inner, &resolver.Options{
		Default: resolver.SegmentOptions{Normalize: resolver.NormalizeTrimLower, NoCache: true, NoBreaker: true},
	})
	require.NoError(tb, err)

	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), lookupTimeout)
		defer cancel()

		_ = res.Shutdown(ctx)
	})

	return res
}

func makers() []backendMaker {
	valkeyBuild := func(tb testing.TB, srv *segmenttest.Server, segs map[string]string, as *credentials) *backend {
		tb.Helper()

		opt := srv.ValkeyOption()
		if as != nil {
			opt.Username, opt.Password = as.user, as.pass
		}

		client, err := valkey.NewClient(opt)
		require.NoError(tb, err)

		valkeySegs, _ := providerSegments(segs)
		prov, err := valkeysegment.New(client, &valkeysegment.Options{
			Segments:         valkeySegs,
			Timeout:          lookupTimeout,
			Observer:         nil,
			Atomic:           nil,
			Logger:           nil,
			Tracing:          tracing.Providers{},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			MissingKey:       "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		})
		require.NoError(tb, err)

		adminStore := valkeyadmin.New(client)
		tb.Cleanup(adminStore.Close)

		sdk, err := valkeystore.New(client)
		require.NoError(tb, err)

		return &backend{
			store: adminStore, relay: prov, provider: wrap(tb, prov), info: valkeyInfo(client),
			admin: valkeyAdmin(client), sdk: sdk, cluster: srv.Cluster,
			seed: valkeySeed(client), unseed: valkeyUnseed(client),
		}
	}

	redisBuild := func(tb testing.TB, srv *segmenttest.Server, segs map[string]string, as *credentials) *backend {
		tb.Helper()

		opts := srv.RedisOptions()
		if as != nil {
			opts.Username, opts.Password = as.user, as.pass
		}

		client := redis.NewUniversalClient(opts)
		_, redisSegs := providerSegments(segs)
		prov, err := redissegment.New(
			client,
			&redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   redisSegs,
				Timeout:    lookupTimeout,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Script:     false,
			},
		)
		require.NoError(tb, err)

		adminStore := redisadmin.New(client)
		tb.Cleanup(adminStore.Close)

		noRetry := *opts
		noRetry.MaxRetries = -1

		sdkClient := redis.NewUniversalClient(&noRetry)

		tb.Cleanup(func() { _ = sdkClient.Close() })

		sdk, err := redisstore.New(sdkClient)
		require.NoError(tb, err)

		return &backend{
			store: adminStore, relay: prov, provider: wrap(tb, prov), info: redisInfo(client),
			admin: redisAdmin(client), sdk: sdk, cluster: srv.Cluster,
			seed: redisSeed(client), unseed: redisUnseed(client),
		}
	}

	valkeyStart := func(tb testing.TB) *segmenttest.Server {
		tb.Helper()

		return segmenttest.StartServer(tb, segmenttest.ValkeyImage)
	}
	redisStart := func(tb testing.TB) *segmenttest.Server {
		tb.Helper()

		return segmenttest.StartServer(tb, segmenttest.RedisImage)
	}

	return []backendMaker{
		{name: "valkey-go on Valkey", start: valkeyStart, build: valkeyBuild},
		{name: "valkey-go on a Valkey cluster", start: segmenttest.StartCluster, build: valkeyBuild},
		{name: "go-redis on Valkey", start: valkeyStart, build: redisBuild},
		{name: "go-redis on a Valkey cluster", start: segmenttest.StartCluster, build: redisBuild},
		{name: "go-redis on Redis", start: redisStart, build: redisBuild},
	}
}

// valkeySeed puts members in a set through the client, with an expiry when ttl is above zero.
func valkeySeed(client valkey.Client) admintest.SeedFunc {
	return func(ctx context.Context, key string, members []string, ttl time.Duration) (int64, error) {
		cmds := valkey.Commands{client.B().Sadd().Key(key).Member(members...).Build()}
		if ttl > 0 {
			cmds = append(cmds, client.B().Pexpire().Key(key).Milliseconds(ttl.Milliseconds()).Build())
		}

		res := client.DoMulti(ctx, cmds...)
		for _, one := range res {
			err := one.Error()
			if err != nil {
				return 0, fmt.Errorf("seed: %w", err)
			}
		}

		added, err := res[0].AsInt64()
		if err != nil {
			return 0, fmt.Errorf("seed: %w", err)
		}

		return added, nil
	}
}

// valkeyUnseed takes members out of a set through the client.
func valkeyUnseed(client valkey.Client) admintest.UnseedFunc {
	return func(ctx context.Context, key string, members []string) (int64, error) {
		removed, err := client.Do(ctx, client.B().Srem().Key(key).Member(members...).Build()).AsInt64()
		if err != nil {
			return 0, fmt.Errorf("unseed: %w", err)
		}

		return removed, nil
	}
}

// redisSeed puts members in a set through the client, with an expiry when ttl is above zero.
func redisSeed(client redis.UniversalClient) admintest.SeedFunc {
	return func(ctx context.Context, key string, members []string, ttl time.Duration) (int64, error) {
		pipe := client.Pipeline()
		add := pipe.SAdd(ctx, key, toAnyArgs(members)...)

		if ttl > 0 {
			pipe.PExpire(ctx, key, ttl)
		}

		_, err := pipe.Exec(ctx)
		if err != nil {
			return 0, fmt.Errorf("seed: %w", err)
		}

		return add.Val(), nil
	}
}

// redisUnseed takes members out of a set through the client.
func redisUnseed(client redis.UniversalClient) admintest.UnseedFunc {
	return func(ctx context.Context, key string, members []string) (int64, error) {
		removed, err := client.SRem(ctx, key, toAnyArgs(members)...).Result()
		if err != nil {
			return 0, fmt.Errorf("unseed: %w", err)
		}

		return removed, nil
	}
}

// valkeyAdmin runs a command on every node of the client.
func valkeyAdmin(client valkey.Client) func(context.Context, ...string) error {
	return func(ctx context.Context, args ...string) error {
		for _, node := range client.Nodes() {
			err := node.Do(ctx, node.B().Arbitrary(args...).Build()).Error()
			if err != nil {
				return fmt.Errorf("%s: %w", args[0], err)
			}
		}

		return nil
	}
}

// redisAdmin runs a command on every master of the client.
func redisAdmin(client redis.UniversalClient) func(context.Context, ...string) error {
	return func(ctx context.Context, args ...string) error {
		anyArgs := toAnyArgs(args)

		if cluster, ok := client.(*redis.ClusterClient); ok {
			err := cluster.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
				return node.Do(ctx, anyArgs...).Err()
			})
			if err != nil {
				return fmt.Errorf("%s: %w", args[0], err)
			}

			return nil
		}

		err := client.Do(ctx, anyArgs...).Err()
		if err != nil {
			return fmt.Errorf("%s: %w", args[0], err)
		}

		return nil
	}
}

func toAnyArgs(args []string) []any {
	out := make([]any, len(args))
	for i, arg := range args {
		out[i] = arg
	}

	return out
}

// valkeyInfo reads a number of INFO memory (used_memory_peak, ...) of the node that serves the client.
func valkeyInfo(client valkey.Client) func(context.Context, string) (int64, error) {
	return func(ctx context.Context, field string) (int64, error) {
		text, err := client.Do(ctx, client.B().Info().Section("memory").Build()).ToString()
		if err != nil {
			return 0, fmt.Errorf("info: %w", err)
		}

		return infoField(text, field)
	}
}

func redisInfo(client redis.UniversalClient) func(context.Context, string) (int64, error) {
	return func(ctx context.Context, field string) (int64, error) {
		text, err := client.Info(ctx, "memory").Result()
		if err != nil {
			return 0, fmt.Errorf("info: %w", err)
		}

		return infoField(text, field)
	}
}

func infoField(text, field string) (int64, error) {
	prefix := field + ":"

	for _, line := range splitLines(text) {
		if len(line) > len(prefix) && line[:len(prefix)] == prefix {
			n, err := strconv.ParseInt(line[len(prefix):], 10, 64)
			if err != nil {
				return 0, fmt.Errorf("info %s: %w", field, err)
			}

			return n, nil
		}
	}

	return 0, fmt.Errorf("%w: %s", errNoInfoField, field)
}

func splitLines(text string) []string {
	var out []string

	start := 0

	for i := range len(text) {
		if text[i] == '\n' {
			line := text[start:i]
			if n := len(line); n > 0 && line[n-1] == '\r' {
				line = line[:n-1]
			}

			out = append(out, line)
			start = i + 1
		}
	}

	return append(out, text[start:])
}

// idSource is an input of n ids, "<prefix>-<i>" one for each line, that calls onLine after each line it has produced.
type idSource struct {
	onLine func(line int)
	prefix string
	rest   []byte
	n      int
	i      int
	mu     sync.Mutex
	ended  bool
}

func (s *idSource) Read(buf []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	written := 0

	for written < len(buf) {
		if len(s.rest) == 0 {
			if s.i >= s.n {
				if !s.ended && s.onLine != nil {
					s.onLine(s.n + 1)
				}

				s.ended = true

				break
			}

			s.rest = []byte(s.prefix + "-" + strconv.Itoa(s.i) + "\n")
			s.i++

			if s.onLine != nil {
				s.onLine(s.i)
			}
		}

		copied := copy(buf[written:], s.rest)
		s.rest = s.rest[copied:]
		written += copied

		if s.onLine != nil && len(s.rest) == 0 {
			break // one line for each read, so that the hook of a line runs between the batches
		}
	}

	if written == 0 {
		return 0, io.EOF
	}

	return written, nil
}

func newReader(tb testing.TB, src io.Reader) *segmentadmin.Reader {
	tb.Helper()

	rd, err := segmentadmin.NewReader(src, segmentadmin.ReaderOptions{})
	require.NoError(tb, err)

	return rd
}

// states asks the relay provider about the ids of a segment in one call.
func states(ctx context.Context, prov segment.Provider, name string, ids ...string) ([]segment.State, error) {
	lookups := make([]segment.Lookup, len(ids))
	for i, id := range ids {
		lookups[i] = segment.Lookup{Segment: name, ID: id}
	}

	err := prov.Contains(ctx, lookups)
	out := make([]segment.State, len(ids))

	for i := range lookups {
		out[i] = lookups[i].State
	}

	if err != nil {
		return out, fmt.Errorf("contains: %w", err)
	}

	return out, nil
}

var errNoInfoField = errors.New("the INFO reply has no such field")

func stringsReader(text string) io.Reader { return strings.NewReader(text) }

// versionKeyOf is the version key of a segment key: outside the prefix of the member keys, which would count it.
func versionKeyOf(key string) string {
	if before, ok := strings.CutSuffix(key, ":"); ok {
		return before + "-version"
	}

	return key + "version"
}

func rowsToken() string {
	return testsecret.Decode("ZTJl")
}

func rowsTmp() string {
	return segRows + ":import:" + rowsToken() + ":new"
}

func rowsOld() string {
	return segRows + ":import:" + rowsToken() + ":old"
}
