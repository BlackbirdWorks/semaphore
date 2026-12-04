//go:build docker

package segmentadmin_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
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

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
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
			t.Run("add, remove and stat", func(t *testing.T) {
				t.Parallel()
				e2eEdits(t, back)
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
			segmentadmin.ImportOptions{Fingerprint: step.fingerprint, AllowEmpty: step.allowEmpty})
		require.NoError(t, err)

		recorded(step.fingerprint)

		if step.allowEmpty {
			card, cardErr := back.store.SCard(ctx, segFP)
			require.NoError(t, cardErr)
			assert.Zero(t, card, "the empty import removed the set")
		}
	}

	// the swap sent again (its reply was lost) is answered "already swapped" and does not touch the record
	const token = "fp-token"

	keys, err := segmentadmin.ImportKeys(segFP, token)
	require.NoError(t, err)

	held, err := back.store.Lock(ctx, keys.Lock, token, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	added, staged, err := back.store.StageAdd(ctx, keys.Lock, keys.Tmp, token, []string{"x"}, time.Minute, true)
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
		newReader(t, stringsReader("\ufeff  Alice@Example.COM \nBOB\nÜnï\nbob\n\n")), segmentadmin.ImportOptions{})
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
	ctx context.Context, store segmentadmin.Store, stop <-chan struct{},
	pings, slowest *atomic.Int64, failed *firstError,
) {
	for {
		select {
		case <-stop:
			return
		default:
		}

		begin := time.Now()

		pingErr := store.Ping(ctx)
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
		segmentadmin.ImportOptions{})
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
		segmentadmin.ImportOptions{})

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
		segmentadmin.ImportOptions{})
	require.NoError(t, err)

	cutCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	src := &idSource{prefix: prefixNew, n: e2eIDs, onLine: func(line int) {
		if line == e2eIDs/2 {
			cancel()
		}
	}}

	rep, err := segmentadmin.Import(cutCtx, back.store, target, newReader(t, src), segmentadmin.ImportOptions{})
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

func e2eEdits(t *testing.T, back *backend) {
	t.Helper()

	ctx := t.Context()
	set := e2eTarget(segEdit, redissegment.LayoutSet)
	keys := e2eTarget(segFlags, redissegment.LayoutKeys)

	for _, target := range []*segmentadmin.Target{set, keys} {
		rep, err := segmentadmin.Edit(
			ctx,
			back.store,
			target,
			newReader(t, stringsReader("Ann\nBen\nann\n")),
			false,
			segmentadmin.EditOptions{},
		)
		require.NoError(t, err)
		assert.Equal(t, int64(2), rep.Added)
		assert.NotEmpty(t, rep.Version)
	}

	name := map[*segmentadmin.Target]string{set: "edit", keys: "flags"}

	for _, target := range []*segmentadmin.Target{set, keys} {
		got, err := states(ctx, back.provider, name[target], "ann", "BEN", "cat")
		require.NoError(t, err)
		assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.NotMember}, got)

		stat, err := segmentadmin.Stat(ctx, back.store, target, 100)
		require.NoError(t, err)
		assert.Equal(t, int64(2), stat.Count)

		rep, err := segmentadmin.Edit(
			ctx,
			back.store,
			target,
			newReader(t, stringsReader("ann\nzed\n")),
			true,
			segmentadmin.EditOptions{},
		)
		require.NoError(t, err)
		assert.Equal(t, int64(1), rep.Removed)

		got, err = states(ctx, back.relay, name[target], "ann", "ben")
		require.NoError(t, err)
		assert.Equal(t, []segment.State{segment.NotMember, segment.Member}, got)

		stat, err = segmentadmin.Stat(ctx, back.store, target, 1)
		require.NoError(t, err)
		assert.Equal(t, int64(1), stat.Count)
	}
}

const (
	segRows   = "semaphore:segment:{rows}"
	rowsLock  = segRows + ":import:lock"
	rowsToken = "e2e"
	rowsTmp   = segRows + ":import:" + rowsToken + ":new"
	rowsOld   = segRows + ":import:" + rowsToken + ":old"
	rowsLast  = segRows + ":import:last"
	rowsDone  = segRows + ":import:committed"
	rowsTheir = memberTheirs
)

// importRows imports size rows with a batch of one and the token of the protocol; onLine runs for each line read.
func importRows(
	t *testing.T, store segmentadmin.Store, target *segmentadmin.Target, onLine func(line int), size int,
	opts segmentadmin.ImportOptions,
) error {
	t.Helper()

	opts.Token = rowsToken
	opts.BatchSize = 1

	_, err := segmentadmin.Import(
		t.Context(),
		store,
		target,
		newReader(t, &idSource{prefix: "row", n: size, onLine: onLine}),
		opts,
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

		_, _, err := back.store.Unlink(ctx, segRows, rowsLock, rowsLast, rowsDone, rowsTmp, rowsOld)
		require.NoError(t, err)

		_, err = back.store.SAdd(ctx, segRows, []string{"x", "y"}, 0)
		require.NoError(t, err)
	}

	liveIntact := func(t *testing.T) {
		t.Helper()

		card, err := back.store.SCard(ctx, segRows)
		require.NoError(t, err)
		assert.Equal(t, int64(2), card, "the live set is untouched")

		exists, _, err := back.store.KeyTTL(ctx, rowsOld)
		require.NoError(t, err)
		assert.False(t, exists, "the live set was never moved away")
	}

	run := func(onLine func(line int), size int, opts segmentadmin.ImportOptions) error {
		return importRows(t, back.store, target, onLine, size, opts)
	}

	t.Run("a temporary key that expires between batches is not swapped in", func(t *testing.T) {
		seed(t)

		err := run(func(line int) {
			if line == 3 {
				_, _, _ = back.store.Unlink(ctx, rowsTmp)
			}
		}, 5, segmentadmin.ImportOptions{})
		require.ErrorIs(t, err, segmentadmin.ErrTempGone, "a batch after the first never recreates the key")
		liveIntact(t)
	})

	t.Run("a temporary key that lost members is not swapped in", func(t *testing.T) {
		seed(t)

		err := run(func(line int) {
			if line == 6 {
				_, _ = back.store.SRem(ctx, rowsTmp, []string{"row-0"})
			}
		}, 5, segmentadmin.ImportOptions{})
		require.ErrorIs(t, err, segmentadmin.ErrIncomplete)
		liveIntact(t)
	})

	t.Run("an edit is refused while an import holds the lock, and applied after", func(t *testing.T) {
		seed(t)

		locked, err := back.store.Lock(ctx, rowsLock, rowsToken, time.Hour)
		require.NoError(t, err)
		require.True(t, locked)

		_, err = segmentadmin.Edit(ctx, back.store, target, newReader(t, stringsReader("added\n")), false,
			segmentadmin.EditOptions{})
		require.ErrorIs(t, err, segmentadmin.ErrImportRunning)
		liveIntact(t)

		require.NoError(t, back.store.Unlock(ctx, rowsLock, rowsLast, rowsDone, rowsToken))

		_, err = segmentadmin.Edit(ctx, back.store, target, newReader(t, stringsReader("added\n")), false,
			segmentadmin.EditOptions{})
		require.NoError(t, err)

		card, err := back.store.SCard(ctx, segRows)
		require.NoError(t, err)
		assert.Equal(t, int64(3), card)
	})

	t.Run("a temporary key deleted before the swap is not swapped in", func(t *testing.T) {
		seed(t)

		err := run(func(line int) {
			if line == 6 {
				_, _, _ = back.store.Unlink(ctx, rowsTmp)
			}
		}, 5, segmentadmin.ImportOptions{})
		require.ErrorIs(t, err, segmentadmin.ErrTempGone)
		liveIntact(t)
	})

	t.Run("a run that lost its lock does not swap and leaves the other run's keys", func(t *testing.T) {
		seed(t)

		_, err := back.store.SAdd(ctx, segRows+":import:"+rowsTheir+":new", []string{memberTheirs}, time.Hour)
		require.NoError(t, err)

		err = run(func(line int) {
			if line == 3 {
				_ = back.store.SetValue(ctx, rowsLock, rowsTheir)
			}
		}, 5, segmentadmin.ImportOptions{})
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
		}, 5, segmentadmin.ImportOptions{})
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
			}, 3, segmentadmin.ImportOptions{})
		}()

		<-started

		_, err := segmentadmin.Import(ctx, back.store, target, newReader(t, stringsReader("loser\n")),
			segmentadmin.ImportOptions{Token: "second"})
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
		_, err := back.store.SAdd(ctx, dead, []string{memberJunk}, time.Hour)
		require.NoError(t, err)
		require.NoError(t, back.store.SetValue(ctx, rowsLast, dead))

		require.NoError(t, run(nil, 2, segmentadmin.ImportOptions{}))

		exists, _, err := back.store.KeyTTL(ctx, dead)
		require.NoError(t, err)
		assert.False(t, exists)
	})
}

// TestE2EWriterACL proves that the writer line of the documentation is enough: a user made from that very line does
// everything the tool does, on every store.
func TestE2EWriterACL(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile("../../../../docs/tooling/segment.md")
	require.NoError(t, err)

	var line string

	for text := range strings.SplitSeq(string(page), "\n") {
		if strings.HasPrefix(text, "ACL SETUSER segwriter ") {
			line = text
		}
	}

	require.NotEmpty(t, line, "the documentation has a writer line")

	args := strings.Fields(strings.Replace(line, ">secret", ">writerpass", 1))

	for _, maker := range makers() {
		t.Run(maker.name, func(t *testing.T) {
			t.Parallel()

			srv := maker.start(t)
			admin := maker.build(t, srv, e2eSegments(), nil)
			require.NoError(t, admin.admin(t.Context(), args...))

			back := maker.build(t, srv, e2eSegments(), &credentials{user: "segwriter", pass: "writerpass"})
			ctx := t.Context()

			set := e2eTarget(segEdit, redissegment.LayoutSet)
			keys := e2eTarget(segFlags, redissegment.LayoutKeys)

			_, importErr := segmentadmin.Import(ctx, back.store, set, newReader(t, &idSource{prefix: "w", n: 3000}),
				segmentadmin.ImportOptions{})
			require.NoError(t, importErr)

			_, importErr = segmentadmin.Import(ctx, back.store, set, newReader(t, &idSource{prefix: "v", n: 10}),
				segmentadmin.ImportOptions{})
			require.NoError(t, importErr)

			for _, target := range []*segmentadmin.Target{set, keys} {
				_, importErr = segmentadmin.Edit(
					ctx,
					back.store,
					target,
					newReader(t, stringsReader("one\ntwo\n")),
					false,
					segmentadmin.EditOptions{},
				)
				require.NoError(t, importErr)
				_, importErr = segmentadmin.Edit(ctx, back.store, target, newReader(t, stringsReader("one\n")), true,
					segmentadmin.EditOptions{})
				require.NoError(t, importErr)

				stat, statErr := segmentadmin.Stat(ctx, back.store, target, 100)
				require.NoError(t, statErr)
				assert.True(t, stat.Exists)
			}

			require.NoError(t, back.store.Ping(ctx))
		})
	}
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

		assert.Equal(t, tt.Want, tt.Run(ctx, t, back.store), tt.Name)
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
		prov, err := valkeysegment.New(client, &valkeysegment.Options{Segments: valkeySegs, Timeout: lookupTimeout})
		require.NoError(tb, err)

		store := valkeyadmin.New(client)
		tb.Cleanup(store.Close)

		return &backend{
			store: store, relay: prov, provider: wrap(tb, prov), info: valkeyInfo(client),
			admin: valkeyAdmin(client),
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
		prov, err := redissegment.New(client, &redissegment.Options{Segments: redisSegs, Timeout: lookupTimeout})
		require.NoError(tb, err)

		store := redisadmin.New(client)
		tb.Cleanup(store.Close)

		return &backend{
			store: store, relay: prov, provider: wrap(tb, prov), info: redisInfo(client),
			admin: redisAdmin(client),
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
