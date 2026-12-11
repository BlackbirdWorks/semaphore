package segmentstest_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const segName = "vip"

func TestMemory_contract(t *testing.T) {
	t.Parallel()

	segmentstest.RunContract(t, func(*testing.T) (store.Store, segmentstest.ExpireFunc) {
		mem := segmentstest.NewMemory()

		return mem, func(_ context.Context, _ *testing.T, ref *store.Ref) { mem.Expire(ref) }
	})
}

func TestMemory_helpers(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mem := segmentstest.NewMemory()
	ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}
	stamp := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)

	mem.Seed(ref, "b", "a")
	mem.Hold(ref, "someone")
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref))
	assert.True(t, mem.Held(ref))

	_, err := mem.WriteMeta(ctx, "m", &store.MetaWrite{
		UpdatedAt: stamp, Layout: store.LayoutSet, Mode: "lookup", Members: 2, HasMembers: true,
	})
	require.NoError(t, err)
	assert.Equal(
		t,
		map[string]string{
			"version":   "1",
			"members":   "2",
			"layout":    "set",
			"mode":      "lookup",
			"updatedAt": "2026-12-09T10:00:00Z",
		},
		mem.Hash("m"),
	)

	require.NoError(t, mem.Announce(ctx, "v", "x"))
	assert.Equal(t, "x", mem.Version("v"))
	require.NoError(t, mem.Unlock(ctx, ref, "someone"))
	assert.Equal(t, []string{"WRITEMETA m", "ANNOUNCE v", "UNLOCK vip"}, mem.Calls())
}

func TestMemory_injection(t *testing.T) {
	t.Parallel()

	ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}
	ops := map[string]func(ctx context.Context, mem *segmentstest.Memory) error{
		"LOCK": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, err := mem.Lock(ctx, ref, "t", time.Minute)

			return wrapped("lock", err)
		},
		"UNLOCK": func(ctx context.Context, mem *segmentstest.Memory) error { return mem.Unlock(ctx, ref, "t") },
		"SCAN": func(ctx context.Context, mem *segmentstest.Memory) error {
			return mem.Scan(ctx, ref, func([]string) error { return nil })
		},
		"CONTAINS": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, err := mem.Contains(ctx, ref, []string{"a"})

			return wrapped("contains", err)
		},
		"APPLY": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, _, err := mem.Apply(ctx, ref, &store.Change{Token: "t", Batches: [][]string{{"a"}}})

			return wrapped("apply", err)
		},
		"REPLACE": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, err := mem.Replace(
				ctx,
				ref,
				&store.Replacement{IDs: slices.Values([]string{"a"}), Token: "t", BatchSize: 1},
			)

			return wrapped("replace", err)
		},
		"COUNT": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, _, err := mem.Count(ctx, ref, 1)

			return wrapped("count", err)
		},
		"ANNOUNCE": func(ctx context.Context, mem *segmentstest.Memory) error { return mem.Announce(ctx, "v", "x") },
		"VALUE": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, _, err := mem.Value(ctx, "v")

			return wrapped("value", err)
		},
		"WRITEMETA": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, err := mem.WriteMeta(ctx, "m", &store.MetaWrite{})

			return wrapped("writemeta", err)
		},
		"META": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, _, err := mem.Meta(ctx, "m")

			return wrapped("meta", err)
		},
	}

	for opName, call := range ops {
		t.Run(opName, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Fail(opName, 1)
			require.ErrorIs(t, call(t.Context(), mem), segmentstest.ErrInjected)

			stopped, cancel := context.WithCancel(t.Context())
			cancel()

			require.ErrorIs(t, call(stopped, segmentstest.NewMemory()), context.Canceled)

			down := segmentstest.NewMemory()
			down.FailFrom(opName, 2)
			_ = call(t.Context(), down) // the first call works
			require.ErrorIs(t, call(t.Context(), down), segmentstest.ErrInjected)

			var after bool

			hooked := segmentstest.NewMemory()
			hooked.AfterCall(opName, func() { after = true })
			_ = call(t.Context(), hooked)

			if opName == "LOCK" || opName == "APPLY" || opName == "REPLACE" {
				assert.True(t, after)
			}
		})
	}
}

// wrapped names the call in an error, and keeps a missing one missing.
func wrapped(call string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%s: %w", call, err)
}

func TestMemory_Replace_releaseFails(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mem := segmentstest.NewMemory()
	ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}

	mem.Fail("RELEASE", 1)

	held, err := mem.Lock(ctx, ref, "t", time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, err = mem.Replace(ctx, ref, &store.Replacement{
		IDs: slices.Values([]string{"a", "b"}), Token: "t", BatchSize: 10,
	})
	require.ErrorIs(t, err, store.ErrNotReleased)
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref)) // the swap happened
	assert.True(t, mem.Held(ref))                         // and the lock stayed

	_, err = mem.WriteMeta(
		ctx, "m", &store.MetaWrite{UpdatedAt: time.Unix(0, 0), Layout: store.LayoutSet, CountSet: ref},
	)
	require.NoError(t, err)
	assert.Equal(t, "2", mem.Hash("m")["members"]) // counted at the write
}

// TestMemory_Mark: Mark sets the pending mark like another writer, and SetPending then reports it as the one it
// replaced.
func TestMemory_Mark(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	mem.Mark("m", "theirs")
	assert.Equal(t, "theirs", mem.Hash("m")["pending"])

	previous, err := mem.SetPending(t.Context(), "m", "mine")
	require.NoError(t, err)
	assert.Equal(t, "theirs", previous)
}
