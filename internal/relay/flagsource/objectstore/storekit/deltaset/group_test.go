package deltaset_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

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

func TestGroup_Pass(t *testing.T) {
	t.Parallel()

	group, err := deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)

	var first *deltaset.Set

	require.NoError(t, group.Pass("a", func(set *deltaset.Set) error {
		first = set

		return nil
	}))
	require.NoError(t, group.Pass("a", func(set *deltaset.Set) error {
		assert.Same(t, first, set, "the set of a key is kept")

		return nil
	}))
	require.ErrorIs(t, group.Pass("a", func(*deltaset.Set) error { return errPass }), errPass)

	require.NoError(t, group.Pass("b", func(set *deltaset.Set) error {
		assert.NotSame(t, first, set)

		return nil
	}))
}

func TestGroup_Pass_OnePassPerKey(t *testing.T) {
	t.Parallel()

	group, err := deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)

	var (
		inside, worst atomic.Int32
		wg            sync.WaitGroup
	)

	for range 8 {
		wg.Go(func() {
			_ = group.Pass("a", func(*deltaset.Set) error {
				now := inside.Add(1)
				worst.Store(max(worst.Load(), now))
				inside.Add(-1)

				return nil
			})
		})
	}

	wg.Wait()
	assert.Equal(t, int32(1), worst.Load())
}

func TestGroup_Pass_DifferentKeysDoNotWait(t *testing.T) {
	t.Parallel()

	group, err := deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)

	hold, release := make(chan struct{}), make(chan struct{})

	go func() {
		_ = group.Pass("slow", func(*deltaset.Set) error {
			close(hold)
			<-release

			return nil
		})
	}()

	<-hold
	require.NoError(t, group.Pass("fast", func(*deltaset.Set) error { return nil }))
	close(release)
}

func TestGroup_Pass_PanicLeavesTheSetAndReleasesTheKey(t *testing.T) {
	t.Parallel()

	group, err := deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)

	require.NoError(t, group.Pass("a", func(set *deltaset.Set) error {
		set.Full(counted(1, item("a", minute, 0, "x")))

		return nil
	}))

	assert.Panics(t, func() {
		_ = group.Pass("a", func(*deltaset.Set) error { panic("the store read blew up") })
	})

	require.NoError(t, group.Pass("a", func(set *deltaset.Set) error {
		assert.Equal(t, map[string]string{"a": "x"}, defs(set), "the previous content is still served")

		return nil
	}))
}

func TestGroup_ForgetRetainStats(t *testing.T) {
	t.Parallel()

	group, err := deltaset.NewGroup(deltaset.Config{Mode: deltaset.CountMode})
	require.NoError(t, err)

	for _, key := range []string{"c", "a", "b", "d"} {
		require.NoError(t, group.Pass(key, func(set *deltaset.Set) error {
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

	require.NoError(t, group.Pass("a", func(set *deltaset.Set) error {
		assert.Equal(t, deltaset.ReasonFirst, set.Plan().Reason, "a forgotten key starts afresh")

		return nil
	}))
}
