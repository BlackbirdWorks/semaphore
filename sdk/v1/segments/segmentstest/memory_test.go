package segmentstest_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const segName = "vip"

// lockedOnly is a store that cannot write without a lock.
type lockedOnly struct{ *segmentstest.Memory }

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

	lease := &store.Lease{Ref: ref, Token: "someone", TTL: time.Minute}

	_, err := mem.WriteMeta(ctx, lease, "m", &store.MetaWrite{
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

	require.NoError(t, mem.Announce(ctx, lease, "v", "x"))
	assert.Equal(t, "x", mem.Version("v"))
	require.NoError(t, mem.Unlock(ctx, ref, "someone"))
	assert.Equal(t, []string{"WRITEMETA m", "ANNOUNCE v", "UNLOCK vip"}, mem.Calls())
}

func TestMemory_injection(t *testing.T) {
	t.Parallel()

	ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}
	lease := &store.Lease{Ref: ref, Token: "t", TTL: time.Minute}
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
		"ANNOUNCE": func(ctx context.Context, mem *segmentstest.Memory) error { return mem.Announce(ctx, lease, "v", "x") },
		"VALUE": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, _, err := mem.Value(ctx, "v")

			return wrapped("value", err)
		},
		"WRITEMETA": func(ctx context.Context, mem *segmentstest.Memory) error {
			_, err := mem.WriteMeta(ctx, lease, "m", &store.MetaWrite{})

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
			//nolint:errcheck // test checks concurrency or faults; return error not under test
			_ = call(t.Context(), down) // the first call works
			require.ErrorIs(t, call(t.Context(), down), segmentstest.ErrInjected)

			var after bool

			hooked := segmentstest.NewMemory()
			hooked.AfterCall(opName, func() { after = true })
			//nolint:errcheck // test checks concurrency or faults; return error not under test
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

// TestMemory_Replace_keepsTheLock: a swap leaves the lock with its token, so the writer can record the change under it.
func TestMemory_Replace_keepsTheLock(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	mem := segmentstest.NewMemory()
	ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}

	held, err := mem.Lock(ctx, ref, "t", time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, err = mem.Replace(ctx, ref, &store.Replacement{
		IDs: slices.Values([]string{"a", "b"}), Token: "t", BatchSize: 10, TTL: time.Minute,
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, mem.Members(ref))
	assert.True(t, mem.Held(ref))

	_, err = mem.WriteMeta(ctx, &store.Lease{Ref: ref, Token: "t", TTL: time.Minute}, "m", &store.MetaWrite{
		UpdatedAt: time.Unix(0, 0), Layout: store.LayoutSet, CountSet: ref,
	})
	require.NoError(t, err)
	assert.Equal(t, "2", mem.Hash("m")["members"]) // counted at the write
}

// TestMemory_Mark: Mark sets the pending mark like another writer, and SetPending then reports it as the one it
// replaced.
func TestMemory_Mark(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}

	mem.Mark("m", "theirs")
	assert.Equal(t, "theirs", mem.Hash("m")["pending"])

	held, err := mem.Lock(t.Context(), ref, "mine", time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	previous, err := mem.SetPending(t.Context(), &store.Lease{Ref: ref, Token: "mine", TTL: time.Minute}, "m", "mine")
	require.NoError(t, err)
	assert.Equal(t, "theirs", previous)
}

// TestMemory_renewNeverShortens: a renewal with a shorter ttl leaves the longer life, and one with a longer ttl extends
// it, by the elapsed clock that the test drives (one clock for the rows, so they run in turn in an isolated process).
func TestMemory_renewNeverShortens(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		renew time.Duration
	}{
		{name: "a shorter renewal leaves the longer life", renew: 10 * time.Second},
		{name: "a longer renewal extends it", renew: 5 * time.Minute},
	}

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		for _, tt := range tests {
			ctx := t.Context()
			mem := segmentstest.NewMemory()
			ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}

			mem.WithLockExpiry()

			held, err := mem.Lock(ctx, ref, "a", time.Minute)
			require.NoError(t, err, tt.name)
			require.True(t, held, tt.name)

			require.NoError(t, mem.Renew(ctx, ref, "a", tt.renew), tt.name)
			ctl.StepElapsed(30 * time.Second) // past the shorter renewal, within the first minute

			other, err := mem.Lock(ctx, ref, "b", time.Minute)
			require.NoError(t, err, tt.name)
			assert.False(t, other, tt.name+": the lock of the first writer is still its own")
		}
	})
}

// TestMemory_lockEndsAtItsInstant: a lock is live while its end is after now. At the exact instant it is over, as a key
// with no time left is on Valkey (the same rule as the DynamoDB adapter), and one millisecond before it is live.
func TestMemory_lockEndsAtItsInstant(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		step      time.Duration
		wantTaken bool // another writer takes the lock
		wantRenew bool // the owner renews it
	}{
		{
			name: "one millisecond before the end", step: time.Minute - time.Millisecond,
			wantTaken: false, wantRenew: true,
		},
		{name: "at the end", step: time.Minute, wantTaken: true, wantRenew: false},
		{name: "after the end", step: time.Minute + time.Millisecond, wantTaken: true, wantRenew: false},
	}

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		for _, tt := range tests {
			ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}

			take := segmentstest.NewMemory()
			take.WithLockExpiry()

			held, err := take.Lock(t.Context(), ref, "a", time.Minute)
			require.NoError(t, err, tt.name)
			require.True(t, held, tt.name)

			renew := segmentstest.NewMemory()
			renew.WithLockExpiry()

			held, err = renew.Lock(t.Context(), ref, "a", time.Minute)
			require.NoError(t, err, tt.name)
			require.True(t, held, tt.name)

			ctl.StepElapsed(tt.step)

			taken, err := take.Lock(t.Context(), ref, "b", time.Minute)
			require.NoError(t, err, tt.name)
			assert.Equal(t, tt.wantTaken, taken, tt.name+": another writer takes the lock")
			assert.Equal(t, tt.wantRenew, renew.Renew(t.Context(), ref, "a", time.Minute) == nil,
				tt.name+": the owner renews the lock")

			ctl.StepElapsed(-tt.step)
		}
	})
}

func TestMemory_Writes(t *testing.T) {
	t.Parallel()

	mem := segmentstest.NewMemory()
	ref := &store.Ref{Name: segName, Key: "k", Layout: store.LayoutSet}

	_, err := mem.Add(t.Context(), ref, []string{"a"})
	require.NoError(t, err)

	_, err = mem.Contains(t.Context(), ref, []string{"a"})
	require.NoError(t, err)

	assert.Equal(t, 1, mem.Writes(), "only the write counts")
}

func (lockedOnly) Add(context.Context, *store.Ref, []string) (int64, error) {
	return 0, store.ErrNoUnlockedWrite
}

func (lockedOnly) Remove(context.Context, *store.Ref, []string) (int64, error) {
	return 0, store.ErrNoUnlockedWrite
}

func TestMemory_contract_lockedOnly(t *testing.T) {
	t.Parallel()

	segmentstest.RunContract(t, func(*testing.T) (store.Store, segmentstest.ExpireFunc) {
		mem := segmentstest.NewMemory()

		return lockedOnly{Memory: mem}, func(_ context.Context, _ *testing.T, ref *store.Ref) { mem.Expire(ref) }
	}, segmentstest.WithoutUnlockedWrite())
}
