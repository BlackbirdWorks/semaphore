package deltaset_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

var errPass = errors.New("the pass failed")

func TestNewGroup(t *testing.T) {
	t.Parallel()

	_, err := deltaset.NewGroup(deltaset.Config{})
	require.ErrorIs(t, err, deltaset.ErrInvalidConfig)

	_, err = deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)
}

func newGroup(t *testing.T) *deltaset.Group {
	t.Helper()

	group, err := deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)

	return group
}

func TestGroup_Pass(t *testing.T) {
	t.Parallel()

	group := newGroup(t)

	var first *deltaset.Set

	require.NoError(t, group.Pass(t.Context(), "a", func(set *deltaset.Set) error {
		first = set

		return nil
	}))
	require.NoError(t, group.Pass(t.Context(), "a", func(set *deltaset.Set) error {
		assert.Same(t, first, set, "the set of a key is kept")

		return nil
	}))
	require.ErrorIs(t, group.Pass(t.Context(), "a", func(*deltaset.Set) error { return errPass }), errPass)

	require.NoError(t, group.Pass(t.Context(), "b", func(set *deltaset.Set) error {
		assert.NotSame(t, first, set)

		return nil
	}))
}

func TestGroup_Pass_EndedContextStartsNothing(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	ran := false
	err := newGroup(t).Pass(ctx, "a", func(*deltaset.Set) error {
		ran = true

		return nil
	})

	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, ran)
}

// TestGroup_Pass_OnePassPerKey holds one pass of a key and shows that a second pass of the SAME key cannot start (it
// gives up when its context ends, and its run never ran), while a pass of another key does. The pass of the other
// key is the proof that the lock is per key, see TestGroup_Pass_KeysRunTogether for the converse.
func TestGroup_Pass_OnePassPerKey(t *testing.T) {
	t.Parallel()

	group := newGroup(t)
	held, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	closeRelease := sync.OnceFunc(func() { close(release) })

	defer closeRelease()

	go func() {
		done <- group.Pass(t.Context(), "a", func(*deltaset.Set) error {
			close(held)
			<-release

			return nil
		})
	}()

	<-held

	var secondRan, otherRan atomic.Bool

	waiting, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()

	err := group.Pass(waiting, "a", func(*deltaset.Set) error {
		secondRan.Store(true)

		return nil
	})

	require.ErrorIs(t, err, context.DeadlineExceeded, "the second pass gave up")
	assert.False(t, secondRan.Load(), "a second pass of the key never ran while the first held it")

	// bounded, so that a lock shared by all keys fails here and does not hang the test
	other, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()

	require.NoError(t, group.Pass(other, "b", func(*deltaset.Set) error {
		otherRan.Store(true)

		return nil
	}))
	assert.True(t, otherRan.Load())

	closeRelease()
	require.NoError(t, <-done, "the pass that held the key was not affected")
	require.NoError(t, group.Pass(t.Context(), "a", func(*deltaset.Set) error { return nil }), "released")
}

// TestGroup_Pass_NeverOverlapsOnOneKey: many passes of one key, each sets a flag while it runs; a pass that finds the
// flag set counts an overlap, asserted here on the test goroutine.
func TestGroup_Pass_NeverOverlapsOnOneKey(t *testing.T) {
	t.Parallel()

	group := newGroup(t)

	var (
		inside   atomic.Bool
		overlaps atomic.Int32
		ran      atomic.Int32
		wg       sync.WaitGroup
	)

	for range 16 {
		wg.Go(func() {
			//nolint:errcheck // test checks concurrency or faults; return error not under test
			_ = group.Pass(t.Context(), "a", func(*deltaset.Set) error {
				if !inside.CompareAndSwap(false, true) {
					overlaps.Add(1)
				}

				ran.Add(1)
				runtime.Gosched()
				inside.Store(false)

				return nil
			})
		})
	}

	wg.Wait()
	assert.Equal(t, int32(16), ran.Load())
	assert.Zero(t, overlaps.Load())
}

// TestGroup_Pass_KeysRunTogether: two keys must be inside their runs at the same time. Each run waits for the other
// one, bounded by a context, so a lock shared by all keys fails by assertion and not by a test timeout.
func TestGroup_Pass_KeysRunTogether(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Second

	group := newGroup(t)
	ctx, cancel := context.WithTimeout(t.Context(), bound)

	defer cancel()

	var (
		arrived, met atomic.Int32
		wg           sync.WaitGroup
		errs         = make(chan error, 2)
		both         = make(chan struct{})
	)

	for _, key := range []string{"a", "b"} {
		wg.Go(func() {
			errs <- group.Pass(ctx, key, func(*deltaset.Set) error {
				if arrived.Add(1) == 2 {
					close(both)
				}

				select {
				case <-both:
					met.Add(1)
				case <-ctx.Done():
				}

				return nil
			})
		})
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	assert.Equal(t, int32(2), met.Load(), "both runs were inside at once")
}

func TestGroup_Pass_PanicLeavesTheSetAndReleasesTheKey(t *testing.T) {
	t.Parallel()

	group := newGroup(t)

	require.NoError(t, group.Pass(t.Context(), "a", func(set *deltaset.Set) error {
		set.Full(counted(1, item("a", minute, 0, "x")))

		return nil
	}))

	assert.Panics(t, func() {
		//nolint:errcheck // test checks concurrency or faults; return error not under test
		_ = group.Pass(t.Context(), "a", func(*deltaset.Set) error { panic("the store read blew up") })
	})

	require.NoError(t, group.Pass(t.Context(), "a", func(set *deltaset.Set) error {
		assert.Equal(t, map[string]string{"a": "x"}, defs(set), "the previous content is still served")

		return nil
	}))
}

// TestGroup_Forget_InFlightPass: the pass in flight finishes on its orphaned set, the next pass of the key gets a
// fresh one, and the orphan is never put back.
func TestGroup_Forget_InFlightPass(t *testing.T) {
	t.Parallel()

	group := newGroup(t)

	var orphan *deltaset.Set

	held, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	closeRelease := sync.OnceFunc(func() { close(release) })

	defer closeRelease()

	go func() {
		done <- group.Pass(t.Context(), "a", func(set *deltaset.Set) error {
			orphan = set

			close(held)
			<-release
			set.Full(counted(1, item("a", minute, 0, "orphan")))

			return nil
		})
	}()

	<-held
	group.Forget("a")

	fresh, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()

	require.NoError(t, group.Pass(fresh, "a", func(set *deltaset.Set) error {
		assert.NotSame(t, orphan, set, "a fresh set")
		assert.Equal(t, deltaset.ReasonFirst, set.Plan().Reason)

		return nil
	}))

	closeRelease()
	require.NoError(t, <-done)

	assert.Equal(t, 1, orphan.Stats().FullPasses, "the in-flight pass finished on its set")
	require.Len(t, group.Stats(), 1)
	assert.Zero(t, group.Stats()[0].Stats.FullPasses, "the orphan was not put back")
}

func TestGroup_Retain_DoesNotGrow(t *testing.T) {
	t.Parallel()

	group := newGroup(t)

	for i := range 200 {
		key := fmt.Sprintf("file-%d", i)

		require.NoError(t, group.Pass(t.Context(), key, func(*deltaset.Set) error { return nil }))
		group.Retain([]string{key})
		assert.Len(t, group.Stats(), 1, "only the listed file is held")
	}
}

func TestGroup_ForgetRetainStats(t *testing.T) {
	t.Parallel()

	group, err := deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)

	for _, key := range []string{"c", "a", "b", "d"} {
		require.NoError(t, group.Pass(t.Context(), key, func(set *deltaset.Set) error {
			set.Full(counted(0))

			return nil
		}))
	}

	keys := func() []string {
		stats := group.Stats()
		out := make([]string, 0, len(stats))

		for _, ks := range stats {
			out = append(out, ks.Key)
		}

		return out
	}

	assert.Equal(t, []string{"a", "b", "c", "d"}, keys(), "sorted")
	assert.Equal(t, 1, group.Stats()[0].Stats.FullPasses)

	group.Forget("a")
	assert.Equal(t, []string{"b", "c", "d"}, keys())

	group.Retain([]string{"c", "x"})
	assert.Equal(t, []string{"c"}, keys())

	require.NoError(t, group.Pass(t.Context(), "a", func(set *deltaset.Set) error {
		assert.Equal(t, deltaset.ReasonFirst, set.Plan().Reason, "a forgotten key starts afresh")

		return nil
	}))
}

// TestGroup_Current: Current is the set of a key the group holds, and nil for a key it holds none for: never read,
// forgotten or retained away. A key that comes back has a new set, so a pass on the old one is told apart.
func TestGroup_Current(t *testing.T) {
	t.Parallel()

	group := newGroup(t)
	assert.Nil(t, group.Current("a"), "never read")

	var first *deltaset.Set

	require.NoError(t, group.Pass(t.Context(), "a", func(set *deltaset.Set) error {
		first = set

		return nil
	}))
	assert.Same(t, first, group.Current("a"))

	group.Retain(nil)
	assert.Nil(t, group.Current("a"), "retained away")

	require.NoError(t, group.Pass(t.Context(), "a", func(*deltaset.Set) error { return nil }))
	assert.NotSame(t, first, group.Current("a"), "a key that came back has a set of its own")

	group.Forget("a")
	assert.Nil(t, group.Current("a"), "forgotten")
}
