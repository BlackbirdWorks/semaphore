package admintest_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

func nonEmpty(in []string) []string {
	if len(in) == 0 {
		return nil
	}

	return in
}

func TestFake_lostReplies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call    func(store *admintest.Fake) error
		applied func(store *admintest.Fake) bool
		name    string
		op      string
	}{
		{name: "a batch", op: "SADD", call: func(store *admintest.Fake) error {
			_, _, err := store.StageAdd(
				t.Context(),
				&segmentadmin.Stage{
					Lock:    lock,
					Tmp:     tmp,
					Token:   token,
					Members: []string{"a"},
					TTL:     time.Hour,
					LockTTL: time.Minute,
					First:   true,
				},
			)
			if err != nil {
				return fmt.Errorf("stage add: %w", err)
			}

			return nil
		}, applied: func(store *admintest.Fake) bool { return len(store.Members(tmp)) == 1 }},
		{name: "the swap", op: "SWAP", call: func(store *admintest.Fake) error {
			_, _, err := store.Commit(t.Context(), commitEmpty())
			if err != nil {
				return fmt.Errorf("commit: %w", err)
			}

			return nil
		}, applied: func(store *admintest.Fake) bool { return slices.Contains(store.Keys(), committed) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			//nolint:errcheck // test helper sets up or probes fake/backend store state
			_, _ = store.Lock(t.Context(), lock, token, time.Hour)
			store.LoseReply(tt.op, 1, false)

			require.ErrorIs(t, tt.call(store), admintest.ErrLostReply, "the call is applied and its reply is lost")
			assert.True(t, tt.applied(store), "the call was applied before its reply was lost")
			require.NoError(t, tt.call(store), "only the nth call loses its reply")
		})
	}
}

func TestFake_failFrom(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	store.FailFrom("PING", 2)

	require.NoError(t, store.Ping(t.Context()))
	require.ErrorIs(t, store.Ping(t.Context()), admintest.ErrInjected)
	require.ErrorIs(t, store.Ping(t.Context()), admintest.ErrInjected)
}

func TestFake_commitMore(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ctx := t.Context()

	//nolint:errcheck // test helper sets up or probes fake/backend store state
	_, _ = store.Lock(ctx, lock, token, time.Hour)
	//nolint:errcheck // test helper sets up or probes fake/backend store state
	_, staged, _ := store.StageAdd(
		ctx,
		&segmentadmin.Stage{
			Lock:    lock,
			Tmp:     tmp,
			Token:   token,
			Members: []string{"a"},
			TTL:     time.Hour,
			LockTTL: time.Minute,
			First:   true,
		},
	)
	require.Equal(t, segmentadmin.Staged, staged)

	first, _, err := store.Commit(ctx, commitOf(1))
	require.NoError(t, err)

	again, _, err := store.Commit(ctx, commitOf(1))
	require.NoError(t, err)

	_, later, err := store.StageAdd(
		ctx,
		&segmentadmin.Stage{
			Lock:    lock,
			Tmp:     tmp,
			Token:   token,
			Members: []string{"b"},
			TTL:     time.Hour,
			LockTTL: time.Minute,
			First:   false,
		},
	)
	require.NoError(t, err)

	store.WithoutUnlink()

	_, fell, err := store.Commit(ctx, &segmentadmin.Commit{
		Lock:      lock,
		Tmp:       tmp,
		Live:      live,
		Old:       old,
		Committed: "p:{s}:import:other",
		Source:    "p:{s}:import:src",
		Token:     token,
		Empty:     true,
	})
	require.NoError(t, err)

	require.NoError(t, store.Unlock(ctx, lock, last, committed, token))

	assert.Equal(t, []any{segmentadmin.Committed, segmentadmin.AlreadyCommitted, segmentadmin.StageTempGone, true},
		[]any{first, again, later, fell})
	assert.NotContains(t, store.Keys(), committed, "the unlock removes the committed key of the run")
}

func TestFake_reads(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ctx := t.Context()

	require.NoError(t, store.SetValue(ctx, last, "v"))

	value, ok, err := store.Value(ctx, last)
	require.NoError(t, err)

	_, found, err := store.Value(ctx, "missing")
	require.NoError(t, err)

	assert.Equal(t, []any{"v", true, false}, []any{value, ok, found})
	assert.Zero(t, store.TTLOf("missing"))
}

func TestFake_claim(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ctx := t.Context()

	stale := "p:{s}:import:dead:new"
	//nolint:errcheck // test helper sets up or probes fake/backend store state
	_, _ = store.Seed(ctx, stale, []string{"junk"}, 0)

	foreign, err := store.Claim(ctx, lock, last, stale, tmp, token) // no lock yet
	require.NoError(t, err)

	//nolint:errcheck // test helper sets up or probes fake/backend store state
	_, _ = store.Lock(ctx, lock, token, time.Hour)

	owned, err := store.Claim(ctx, lock, last, stale, tmp, token)
	require.NoError(t, err)

	recorded, _, err := store.Value(ctx, last)
	require.NoError(t, err)

	assert.Equal(
		t,
		[]any{false, true, tmp, []string(nil)},
		[]any{foreign, owned, recorded, nonEmpty(store.Members(stale))},
	)
}

func TestFake_lockAgain(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ctx := t.Context()

	//nolint:errcheck // test helper sets up or probes fake/backend store state
	first, _ := store.Lock(ctx, lock, token, time.Hour)
	//nolint:errcheck // test helper sets up or probes fake/backend store state
	again, _ := store.Lock(ctx, lock, token, time.Hour)
	//nolint:errcheck // test helper sets up or probes fake/backend store state
	other, _ := store.Lock(ctx, lock, "other", time.Hour)

	assert.Equal(t, []bool{true, true, false}, []bool{first, again, other})
}

func TestFake_afterCall(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ran := make(chan struct{}, 1)

	store.AfterCall("LOCK", func() { ran <- struct{}{} })

	_, err := store.Lock(t.Context(), lock, token, time.Hour)
	require.NoError(t, err)

	select {
	case <-ran:
	default:
		require.FailNow(t, "the hook did not run after the call")
	}
}
