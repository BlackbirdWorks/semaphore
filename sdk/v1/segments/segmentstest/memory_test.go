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

func TestMemory_contract(t *testing.T) {
	t.Parallel()

	segmentstest.RunContract(t, func(*testing.T) store.Store { return segmentstest.NewMemory() })
}

func TestMemory_helpers(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mem := segmentstest.NewMemory()
	ref := &store.Ref{Name: "vip", Key: "k", Layout: store.LayoutSet}

	mem.Seed(ref, "b", "a")
	mem.Hold(ref, "someone")
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref))
	assert.True(t, mem.Held(ref))

	_, err := mem.WriteMeta(ctx, "m", &store.MetaWrite{UpdatedAt: "t", Layout: "set", Mode: "lookup", Members: 2})
	require.NoError(t, err)
	assert.Equal(
		t,
		map[string]string{"version": "1", "members": "2", "layout": "set", "mode": "lookup", "updatedAt": "t"},
		mem.Hash("m"),
	)

	require.NoError(t, mem.Announce(ctx, "v", "x"))
	assert.Equal(t, "x", mem.Version("v"))
	require.NoError(t, mem.Unlock(ctx, ref, "someone"))
	assert.Equal(t, []string{"WRITEMETA m", "ANNOUNCE v", "UNLOCK vip"}, mem.Calls())
}

func TestMemory_injection(t *testing.T) {
	t.Parallel()

	ref := &store.Ref{Name: "vip", Key: "k", Layout: store.LayoutSet}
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
			return mem.Replace(
				ctx,
				ref,
				&store.Replacement{IDs: slices.Values([]string{"a"}), Token: "t"},
			)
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
