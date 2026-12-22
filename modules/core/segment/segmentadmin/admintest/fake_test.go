package admintest_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
)

const (
	otherToken = "other"
	memberKey1 = "p:1"
	memberKey2 = "p:2"
	memberKey3 = "p:3"
	member1    = "k:1"
	member2    = "k:2"
	live       = "p:{s}"
	tmp        = "p:{s}:import:t:new"
	old        = "p:{s}:import:t:old"
	lock       = "p:{s}:import:lock"
	last       = "p:{s}:import:last"
	committed  = "p:{s}:import:committed"
	token      = "t"
)

// errStopScan is what a page callback returns to end a scan.
var errStopScan = errors.New("stop")

func commitOf(want int64) *segmentadmin.Commit {
	return &segmentadmin.Commit{
		Lock:      lock,
		Tmp:       tmp,
		Live:      live,
		Old:       old,
		Committed: committed,
		Source:    committed + "s",
		Token:     token,
		Want:      want,
		OldTTL:    time.Minute,
	}
}

func commitEmpty() *segmentadmin.Commit {
	commit := commitOf(0)
	commit.Empty = true

	return commit
}

func TestFake_commit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		prepare    func(ctx context.Context, store *admintest.Fake)
		commit     *segmentadmin.Commit
		name       string
		wantLive   []string
		wantOld    []string
		wantResult segmentadmin.CommitResult
	}{
		{
			name: "swaps and keeps the old set",
			prepare: func(ctx context.Context, store *admintest.Fake) {
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Seed(ctx, live, []string{"a"}, 0)
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Lock(ctx, lock, token, time.Hour)
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _, _ = store.StageAdd(
					ctx,
					&segmentadmin.Stage{
						Lock:    lock,
						Tmp:     tmp,
						Token:   token,
						Members: []string{"b", "c"},
						TTL:     time.Hour,
						LockTTL: time.Minute,
						First:   true,
					},
				)
			},
			commit: commitOf(2), wantLive: []string{"b", "c"}, wantOld: []string{"a"},
		},
		{
			name: "refuses a lock that is not the run's",
			prepare: func(ctx context.Context, store *admintest.Fake) {
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Seed(ctx, live, []string{"a"}, 0)
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Lock(ctx, lock, "other", time.Hour)
			},
			commit: commitOf(1), wantResult: segmentadmin.LockLost, wantLive: []string{"a"},
		},
		{
			name: "refuses a missing temporary key",
			prepare: func(ctx context.Context, store *admintest.Fake) {
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Seed(ctx, live, []string{"a"}, 0)
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Lock(ctx, lock, token, time.Hour)
			},
			commit: commitOf(1), wantResult: segmentadmin.TempGone, wantLive: []string{"a"},
		},
		{
			name: "refuses another cardinality",
			prepare: func(ctx context.Context, store *admintest.Fake) {
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Seed(ctx, live, []string{"a"}, 0)
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Lock(ctx, lock, token, time.Hour)
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _, _ = store.StageAdd(
					ctx,
					&segmentadmin.Stage{
						Lock:    lock,
						Tmp:     tmp,
						Token:   token,
						Members: []string{"b"},
						TTL:     time.Hour,
						LockTTL: time.Minute,
						First:   true,
					},
				)
			},
			commit: commitOf(2), wantResult: segmentadmin.CountMismatch, wantLive: []string{"a"},
		},
		{
			name: "an empty import removes the live set",
			prepare: func(ctx context.Context, store *admintest.Fake) {
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Seed(ctx, live, []string{"a"}, 0)
				//nolint:errcheck // test helper sets up or probes fake/backend store state
				_, _ = store.Lock(ctx, lock, token, time.Hour)
			},
			commit: commitEmpty(),
		},
		{
			name:    "keys of two slots are refused as a cluster refuses them",
			prepare: func(context.Context, *admintest.Fake) {},
			commit: &segmentadmin.Commit{
				Lock: lock, Tmp: "elsewhere", Live: live, Old: old, Token: token, Want: 1,
			},
			wantResult: segmentadmin.LockLost, wantErr: admintest.ErrCrossSlot,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			tt.prepare(t.Context(), store)

			result, _, err := store.Commit(t.Context(), tt.commit)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantResult, result)
			assert.ElementsMatch(t, tt.wantLive, store.Members(live))
			assert.ElementsMatch(t, tt.wantOld, store.Members(old))
		})
	}
}

func TestFake_lock(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ctx := t.Context()

	first, err := store.Lock(ctx, lock, token, time.Hour)
	require.NoError(t, err)

	second, err := store.Lock(ctx, lock, "other", time.Hour)
	require.NoError(t, err)

	require.NoError(t, store.SetValue(ctx, last, tmp))
	require.NoError(t, store.Unlock(ctx, lock, last, committed, "other"))

	holder, held, err := store.Value(ctx, lock)
	require.NoError(t, err)

	require.NoError(t, store.Unlock(ctx, lock, last, committed, token))

	//nolint:errcheck // test helper sets up or probes fake/backend store state
	_, afterLock, _ := store.Value(ctx, lock)
	//nolint:errcheck // test helper sets up or probes fake/backend store state
	_, afterLast, _ := store.Value(ctx, last)

	assert.Equal(t, []any{true, false, token, true, false, false},
		[]any{first, second, holder, held, afterLock, afterLast})
}

func TestFake_stageAdd(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ctx := t.Context()

	//nolint:errcheck // test helper sets up or probes fake/backend store state
	_, _ = store.Lock(ctx, lock, token, time.Hour)

	added, held, err := store.StageAdd(
		ctx,
		&segmentadmin.Stage{
			Lock:    lock,
			Tmp:     tmp,
			Token:   token,
			Members: []string{"a", "a", "b"},
			TTL:     time.Minute,
			LockTTL: time.Minute,
			First:   true,
		},
	)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(2), segmentadmin.Staged, time.Minute}, []any{added, held, store.TTLOf(tmp)})

	added, held, err = store.StageAdd(
		ctx,
		&segmentadmin.Stage{
			Lock:    lock,
			Tmp:     tmp,
			Token:   otherToken,
			Members: []string{"c"},
			TTL:     time.Minute,
			LockTTL: time.Minute,
			First:   true,
		},
	)
	require.NoError(t, err)
	assert.Equal(
		t,
		[]any{int64(0), segmentadmin.StageLockLost, []string{"a", "b"}},
		[]any{added, held, store.Members(tmp)},
	)
}

func TestFake_commands(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	ctx := t.Context()

	require.NoError(t, store.Ping(ctx))

	added, err := store.Seed(ctx, live, []string{"a", "b", "c"}, time.Hour)
	require.NoError(t, err)

	removed, err := store.Unseed(ctx, live, []string{"a", "zz"})
	require.NoError(t, err)

	created, err := store.SetKeys(ctx, []string{member1, member2, member1})
	require.NoError(t, err)

	counted, more, err := store.CountKeys(ctx, "k:", 1)
	require.NoError(t, err)

	card, err := store.SCard(ctx, live)
	require.NoError(t, err)

	exists, ttl, err := store.KeyTTL(ctx, live)
	require.NoError(t, err)

	gone, _, err := store.Unlink(ctx, live, "missing")
	require.NoError(t, err)

	assert.Equal(t, []any{int64(3), int64(1), int64(2), 1, true, int64(2), true, time.Hour, int64(1)},
		[]any{added, removed, created, counted, more, card, exists, ttl, gone})
	assert.Equal(t, []string{member1, member2}, store.Keys())
	assert.Contains(t, store.Calls(), "PING ")

	store.Delete(member1)
	store.Close()
	assert.Equal(t, []string{member2}, store.Keys())
}

func TestFake_failures(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	store.Fail("SADD", 2)

	_, err := store.Seed(t.Context(), live, []string{"a"}, 0)
	require.NoError(t, err)

	_, err = store.Seed(t.Context(), live, []string{"b"}, 0)
	require.ErrorIs(t, err, admintest.ErrInjected)
	require.ErrorIs(t, err, segmentadmin.ErrStore)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, store.Ping(ctx), context.Canceled)

	store.WithoutUnlink()

	_, fell, err := store.Unlink(t.Context(), live)
	require.NoError(t, err)
	assert.True(t, fell)
}

func TestFake_readAndWriteCases(t *testing.T) {
	t.Parallel()

	for _, tt := range admintest.StoreCases() {
		if !slices.Contains(newCases(), tt.Name) {
			continue
		}

		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.Want, tt.Run(t.Context(), t, admintest.New().Subject()))
		})
	}
}

// newCases are the cases of the commands that read members and write batches and metadata.
func newCases() []string {
	return []string{
		"the members of a set are read by cursor",
		"the keys under a prefix are read by cursor",
		"a run of batches is applied only while the lock holds the token",
		"the metadata counts its version and keeps the members",
	}
}

func TestFake_scans(t *testing.T) {
	t.Parallel()

	fake := admintest.New()
	fake.WithPageSize(2, true)

	_, err := fake.Seed(t.Context(), live, []string{"a", "b", "c"}, 0)
	require.NoError(t, err)

	_, err = fake.SetKeys(t.Context(), []string{memberKey1, memberKey2, memberKey3, "q:1"})
	require.NoError(t, err)

	var members, keys [][]string

	require.NoError(t, fake.EachMember(t.Context(), live, func(page []string) error {
		members = append(members, page)

		return nil
	}))
	require.NoError(t, fake.EachKey(t.Context(), "p:", func(page []string) error {
		keys = append(keys, page)

		return nil
	}))

	assert.Equal(t, [][]string{{"a", "b"}, {"a", "b"}, {"c"}, {"c"}}, members)
	assert.Equal(
		t,
		[][]string{{memberKey1, memberKey2}, {memberKey1, memberKey2}, {memberKey3, live}, {memberKey3, live}},
		keys,
	)

	stop := errStopScan

	require.ErrorIs(t, fake.EachMember(t.Context(), live, func([]string) error { return stop }), stop)

	fake.Fail("SSCAN", 1)
	require.ErrorIs(t, fake.EachMember(t.Context(), live, func([]string) error { return nil }), admintest.ErrInjected)

	fake.Fail("SCAN", 1)
	require.ErrorIs(t, fake.EachKey(t.Context(), "p:", func([]string) error { return nil }), admintest.ErrInjected)

	fake.Fail("HSET", 1)
	_, pendErr := fake.SetPending(t.Context(), admintest.Unguarded(), live, "x")
	require.ErrorIs(t, pendErr, admintest.ErrInjected)

	fake.Fail("UNPEND", 1)
	require.ErrorIs(t, fake.ClearPending(t.Context(), admintest.Unguarded(), live, "x"), admintest.ErrInjected)

	fake.Fail("HGETALL", 1)

	_, _, err = fake.Fields(t.Context(), live)
	require.ErrorIs(t, err, admintest.ErrInjected)

	assert.Equal(t, []string{memberKey1, memberKey2, memberKey3, live, "q:1"}, fake.Keys())
}

// TestFake_lockTTL: the lock of the fake records the ttl that it is taken with, a refresh by the stage step records the
// new one, and another holder is refused: no lock of the fake lives for ever.
func TestFake_lockTTL(t *testing.T) {
	t.Parallel()

	const key, token, other = "p:{s}:import:lock", "run-a", "run-b"

	fake := admintest.New()

	held, err := fake.Lock(t.Context(), key, token, time.Minute)
	require.NoError(t, err)
	assert.True(t, held)

	exists, ttl, err := fake.KeyTTL(t.Context(), key)
	require.NoError(t, err)
	assert.True(t, exists)
	assert.Equal(t, time.Minute, ttl)

	held, err = fake.Lock(t.Context(), key, other, time.Hour)
	require.NoError(t, err)
	assert.False(t, held, "a lock that another run holds is refused")

	_, ttl, err = fake.KeyTTL(t.Context(), key)
	require.NoError(t, err)
	assert.Equal(t, time.Minute, ttl, "the refused call changed nothing")
}
