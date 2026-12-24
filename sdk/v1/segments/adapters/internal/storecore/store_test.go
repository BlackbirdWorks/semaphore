package storecore_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/internal/storecore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The names of the calls that the tables run.
const (
	opLock              = "lock"
	opRenew             = "renew"
	opUnlock            = "unlock"
	opScan              = "scan"
	opCount             = "count"
	opValue             = "value"
	opMeta              = "meta"
	opAnnounce          = "announce"
	opAnnounceElsewhere = "announce elsewhere"
	opWriteMeta         = "write meta"
	opSetPending        = "set pending"
	opClearPending      = "clear pending"
	opApply             = "apply"
	opApplyRemove       = "apply remove"
	opReplace           = "replace"
	segKey              = "seg:{s}:"
)

// metaName is the reserved key of the segments of the tests, under their prefix.
const metaName = "meta"

var errLookup = errors.New("lookup refused")

var _ storecore.Backend = (*backend)(nil)

// backend is the in-memory admin store with the two plain commands of the core.
type backend struct {
	*admintest.Fake
	*script
}

// script is what a test makes the plain commands do, and what they were asked.
type script struct {
	lookupErr error
	putErr    error
	lookups   [][]string
	puts      [][]string
	short     bool
}

type formatErrBackend struct {
	*backend
}

// env is what one row of a table runs against.
type env struct {
	core  *storecore.Store
	ref   *store.Ref
	lease *store.Lease
}

func newBackend() *backend { return &backend{Fake: admintest.New(), script: &script{}} }

func (b *backend) Lookup(_ context.Context, key string, ids []string, keysLayout bool) ([]bool, error) {
	b.lookups = append(b.lookups, ids)

	if b.lookupErr != nil {
		return nil, b.lookupErr
	}

	out := make([]bool, 0, len(ids))

	for _, id := range ids {
		if keysLayout {
			out = append(out, slices.Contains(b.Keys(), key+id))
		} else {
			out = append(out, slices.Contains(b.Members(key), id))
		}
	}

	if b.short {
		return out[:len(out)-1], nil
	}

	return out, nil
}

func (b *backend) Put(ctx context.Context, key string, ids []string, remove bool) (int64, error) {
	b.puts = append(b.puts, ids)

	if b.putErr != nil {
		return 0, b.putErr
	}

	if remove {
		n, err := b.Unseed(ctx, key, ids)

		return n, errOf(err)
	}

	n, err := b.Seed(ctx, key, ids, 0)

	return n, errOf(err)
}

func TestStore_contract(t *testing.T) {
	t.Parallel()

	segmentstest.RunContract(t, func(t *testing.T) (store.Store, segmentstest.ExpireFunc) {
		t.Helper()

		back := newBackend()

		return storecore.New(back), func(ctx context.Context, t *testing.T, ref *store.Ref) {
			t.Helper()

			keys, err := segmentadmin.ImportKeys(ref.Key, "")
			require.NoError(t, err)

			token, ok := back.Holder(keys.Lock)
			require.True(t, ok)
			require.NoError(t, back.Unlock(ctx, keys.Lock, "", "", token))
		}
	})
}

func TestStore_contains(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure error
		name    string
		layout  store.Layout
		wantErr string
		seed    []string
		ids     []string
		want    []bool
		short   bool
	}{
		{name: "no ids", layout: store.LayoutSet, ids: nil, want: []bool{}},
		{
			name: "set", layout: store.LayoutSet, seed: []string{"a", "b"}, ids: []string{"a", "x", "b"},
			want: []bool{true, false, true},
		},
		{
			name: "keys, reserved key is no member", layout: store.LayoutKeys, seed: []string{"a", metaName},
			ids: []string{"a", metaName}, want: []bool{true, false},
		},
		{
			name: "backend error", layout: store.LayoutSet, ids: []string{"a"}, failure: errLookup,
			wantErr: "lookup refused",
		},
		{
			name: "wrong count", layout: store.LayoutSet, ids: []string{"a", "b"}, short: true,
			wantErr: "1 answers for 2 ids",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			back := newBackend()
			back.lookupErr, back.short = tt.failure, tt.short
			ref := &store.Ref{Name: "s", Key: segKey, Layout: tt.layout, Reserved: []string{segKey + metaName}}

			if tt.layout == store.LayoutKeys {
				var keys []string
				for _, id := range tt.seed {
					keys = append(keys, ref.Key+id)
				}

				_, err := back.SetKeys(t.Context(), keys)
				require.NoError(t, err)
			} else {
				_, err := back.Seed(t.Context(), ref.Key, tt.seed, 0)
				require.NoError(t, err)
			}

			got, err := storecore.New(back).Contains(t.Context(), ref, tt.ids)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestStore_putAndRemove(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure error
		name    string
		layout  store.Layout
		wantErr string
		ids     []string
		want    int64
		wantPut int
		remove  bool
	}{
		{name: "add to a set", layout: store.LayoutSet, ids: []string{"a", "b"}, want: 1, wantPut: 1},
		{
			name:    "remove from a set",
			layout:  store.LayoutSet,
			remove:  true,
			ids:     []string{"a", "zz"},
			want:    1,
			wantPut: 1,
		},
		{name: "no ids", layout: store.LayoutSet, want: 0},
		{name: "add keys", layout: store.LayoutKeys, ids: []string{"a", "b", "c"}, want: 3},
		{name: "remove keys", layout: store.LayoutKeys, remove: true, ids: []string{"a"}, want: 0},
		{
			name:    "backend error",
			layout:  store.LayoutSet,
			ids:     []string{"a"},
			failure: errLookup,
			wantErr: "lookup refused",
			wantPut: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			back := newBackend()
			back.putErr = tt.failure
			core := storecore.New(back)
			ref := &store.Ref{Name: "s", Key: segKey, Layout: tt.layout}

			_, err := back.Seed(t.Context(), ref.Key, []string{"a"}, 0)
			require.NoError(t, err)

			op := core.Add
			if tt.remove {
				op = core.Remove
			}

			got, err := op(t.Context(), ref, tt.ids)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Len(t, back.puts, tt.wantPut)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Len(t, back.puts, tt.wantPut)
		})
	}
}

func TestStore_badInput(t *testing.T) {
	t.Parallel()

	ref := &store.Ref{Name: "s", Key: segKey, Layout: store.LayoutSet}
	keysRef := &store.Ref{Name: "s", Key: segKey, Layout: store.LayoutKeys}
	lease := &store.Lease{Ref: ref, Token: "", TTL: time.Minute}

	tests := []struct {
		want error
		run  func(core *storecore.Store) error
		name string
	}{
		{name: "apply without token", run: func(c *storecore.Store) error {
			_, _, err := c.Apply(context.Background(), ref, &store.Change{})

			return errOf(err)
		}, want: store.ErrBadOptions},
		{name: "replace without token", run: func(c *storecore.Store) error {
			_, err := c.Replace(context.Background(), ref, &store.Replacement{})

			return errOf(err)
		}, want: store.ErrBadOptions},
		{name: "replace of the keys layout", run: func(c *storecore.Store) error {
			_, err := c.Replace(context.Background(), keysRef, &store.Replacement{Token: "t"})

			return errOf(err)
		}, want: store.ErrUnsupported},
		{name: "announce without a lease", run: func(c *storecore.Store) error {
			return errOf(c.Announce(context.Background(), lease, "k", "v"))
		}, want: store.ErrBadOptions},
		{name: "write the metadata without a lease", run: func(c *storecore.Store) error {
			_, err := c.WriteMeta(context.Background(), lease, "k", &store.MetaWrite{})

			return errOf(err)
		}, want: store.ErrBadOptions},
		{name: "set pending without a lease", run: func(c *storecore.Store) error {
			_, err := c.SetPending(context.Background(), lease, "k", "id")

			return errOf(err)
		}, want: store.ErrBadOptions},
		{name: "clear pending without a lease", run: func(c *storecore.Store) error {
			return errOf(c.ClearPending(context.Background(), lease, "k", "id"))
		}, want: store.ErrBadOptions},
		{name: "lock of a bad key", run: func(c *storecore.Store) error {
			_, err := c.Lock(context.Background(), &store.Ref{}, "t", time.Minute)

			return errOf(err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.run(storecore.New(newBackend()))
			require.Error(t, err)

			if tt.want != nil {
				require.ErrorIs(t, err, tt.want)
			}
		})
	}
}

func TestStore_fixedAnswers(t *testing.T) {
	t.Parallel()

	core := storecore.New(newBackend())

	assert.Zero(t, core.Concurrency())
	assert.NoError(t, core.Check(t.Context(), nil, nil, nil))
}

// errOf keeps the error of a call that the table needs only as an error.
func errOf(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("call: %w", err)
}

// ops are the calls of the store, each reduced to its error.
func ops() map[string]func(ctx context.Context, call *env) error {
	return map[string]func(ctx context.Context, call *env) error{
		opLock: func(ctx context.Context, call *env) error {
			_, err := call.core.Lock(ctx, call.ref, "other", time.Minute)

			return errOf(err)
		},
		opRenew: func(ctx context.Context, call *env) error {
			return errOf(call.core.Renew(ctx, call.ref, call.lease.Token, time.Minute))
		},
		opUnlock: func(ctx context.Context, call *env) error {
			return errOf(call.core.Unlock(ctx, call.ref, call.lease.Token))
		},
		opScan: func(ctx context.Context, call *env) error {
			return errOf(call.core.Scan(ctx, call.ref, func([]string) error { return nil }))
		},
		opCount: func(ctx context.Context, call *env) error {
			_, _, err := call.core.Count(ctx, call.ref, 10)

			return errOf(err)
		},
		opValue: func(ctx context.Context, call *env) error {
			_, _, err := call.core.Value(ctx, "k")

			return errOf(err)
		},
		opMeta: func(ctx context.Context, call *env) error {
			_, _, err := call.core.Meta(ctx, "k")

			return errOf(err)
		},
		opAnnounce: func(ctx context.Context, call *env) error {
			return errOf(call.core.Announce(ctx, call.lease, call.ref.Key+"v", "1"))
		},
		opAnnounceElsewhere: func(ctx context.Context, call *env) error {
			return errOf(call.core.Announce(ctx, call.lease, "elsewhere:{other}", "1"))
		},
		opWriteMeta: func(ctx context.Context, call *env) error {
			_, err := call.core.WriteMeta(
				ctx,
				call.lease,
				call.ref.Key+"m",
				&store.MetaWrite{CountSet: &store.Ref{Key: "c:{s}"}},
			)

			return errOf(err)
		},
		opSetPending: func(ctx context.Context, call *env) error {
			_, err := call.core.SetPending(ctx, call.lease, call.ref.Key+"m", "id")

			return errOf(err)
		},
		opClearPending: func(ctx context.Context, call *env) error {
			return errOf(call.core.ClearPending(ctx, call.lease, call.ref.Key+"m", "id"))
		},
		opApply: func(ctx context.Context, call *env) error {
			change := &store.Change{Token: call.lease.Token, Batches: [][]string{{"a"}}, TTL: time.Minute}
			_, _, err := call.core.Apply(ctx, call.ref, change)

			return errOf(err)
		},
		opApplyRemove: func(ctx context.Context, call *env) error {
			change := &store.Change{Token: call.lease.Token, Batches: [][]string{{"a"}}, TTL: time.Minute, Remove: true}
			_, _, err := call.core.Apply(ctx, call.ref, change)

			return errOf(err)
		},
		opReplace: func(ctx context.Context, call *env) error {
			rep := &store.Replacement{
				Token:     call.lease.Token,
				IDs:       slices.Values([]string{"a"}),
				BatchSize: 10,
				TTL:       time.Minute,
			}
			_, err := call.core.Replace(ctx, call.ref, rep)

			return errOf(err)
		},
	}
}

func TestStore_backendFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		op     string
		fail   string
		layout store.Layout
	}{
		{name: "lock", op: opLock, fail: "LOCK"},
		{name: "renew", op: opRenew, fail: "RENEW"},
		{name: "unlock", op: opUnlock, fail: "UNLOCK"},
		{name: "scan a set", op: opScan, fail: "SSCAN"},
		{name: "scan member keys", op: opScan, fail: "SCAN", layout: store.LayoutKeys},
		{name: "count a set", op: opCount, fail: "SCARD"},
		{name: "count member keys", op: opCount, fail: "SCAN", layout: store.LayoutKeys},
		{name: "value", op: opValue, fail: "GET"},
		{name: "meta", op: opMeta, fail: "HGETALL"},
		{name: "announce", op: opAnnounce, fail: "ANNOUNCE"},
		{name: "write the metadata", op: opWriteMeta, fail: "META"},
		{name: "set pending", op: opSetPending, fail: "HSET"},
		{name: "clear pending", op: opClearPending, fail: "UNPEND"},
		{name: "renew of a lock in another slot", op: opAnnounceElsewhere, fail: "RENEW"},
		{name: "apply a set", op: opApply, fail: "APPLY"},
		{name: "check the lock of the member keys", op: opApply, fail: "APPLY", layout: store.LayoutKeys},
		{name: "create member keys", op: opApply, fail: "SETKEYS", layout: store.LayoutKeys},
		{name: "remove member keys", op: opApplyRemove, fail: "UNLINK", layout: store.LayoutKeys},
		{name: "swap", op: opReplace, fail: "SWAP"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			back := newBackend()
			core := storecore.New(back)
			ref := &store.Ref{Name: "s", Key: segKey, Layout: tt.layout}
			lease := &store.Lease{Ref: ref, Token: lockToken, TTL: time.Minute}

			held, err := core.Lock(t.Context(), ref, lease.Token, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			back.FailFrom(tt.fail, 1)

			err = ops()[tt.op](t.Context(), &env{core: core, ref: ref, lease: lease})
			require.Error(t, err)
			assert.ErrorIs(t, err, admintest.ErrInjected)
		})
	}
}

func TestStore_lockNotHeld(t *testing.T) {
	t.Parallel()

	ref := &store.Ref{Name: "s", Key: segKey, Layout: store.LayoutSet}

	for _, kind := range []string{opRenew, opAnnounce, opWriteMeta, opSetPending, opClearPending, opReplace} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			call := &env{
				core:  storecore.New(newBackend()),
				ref:   ref,
				lease: &store.Lease{Ref: ref, Token: "nobody", TTL: time.Minute},
			}

			require.ErrorIs(t, ops()[kind](t.Context(), call), store.ErrLockNotHeld)
		})
	}
}

func TestStore_applyWithoutMembersChecksTheLock(t *testing.T) {
	t.Parallel()

	core := storecore.New(newBackend())
	ref := &store.Ref{Name: "s", Key: segKey, Layout: store.LayoutKeys}

	held, err := core.Lock(t.Context(), ref, lockToken, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, held, err = core.Apply(t.Context(), ref, &store.Change{Token: lockToken, TTL: time.Minute})
	require.NoError(t, err)
	assert.True(t, held)

	_, held, err = core.Apply(t.Context(), ref, &store.Change{Token: "other", TTL: time.Minute})
	require.NoError(t, err)
	assert.False(t, held)
}

func (*formatErrBackend) WriteMeta(
	context.Context, *segmentadmin.Guard, string, *segmentadmin.MetaWrite,
) (int64, error) {
	return 0, segmentadmin.ErrUnsupportedFormat
}

func (*formatErrBackend) SetPending(context.Context, *segmentadmin.Guard, string, string) (string, error) {
	return "", segmentadmin.ErrUnsupportedFormat
}

func TestStore_UnsupportedFormatAndBadMeta(t *testing.T) {
	t.Parallel()

	ref := &store.Ref{Name: "s", Key: segKey, Layout: store.LayoutSet}
	lease := &store.Lease{Ref: ref, Token: lockToken, TTL: time.Minute}
	back := &formatErrBackend{backend: newBackend()}
	core := storecore.New(back)

	held, err := core.Lock(t.Context(), ref, lockToken, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, err = core.WriteMeta(t.Context(), lease, "m", &store.MetaWrite{
		UpdatedAt: time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC),
		Layout:    store.LayoutSet, Mode: store.ModeSnapshot, Format: 1,
	})
	require.ErrorIs(t, err, store.ErrUnsupportedFormat)

	_, err = core.SetPending(t.Context(), lease, "m", "p-1")
	require.ErrorIs(t, err, store.ErrUnsupportedFormat)

	back.LinkMeta(func(string) map[string]string {
		return map[string]string{"format": "2", "pending": "p-1"}
	})

	meta, found, err := core.Meta(t.Context(), "m")
	require.ErrorIs(t, err, store.ErrUnsupportedFormat)
	assert.True(t, found)
	assert.Equal(t, 2, meta.Format)
	assert.True(t, meta.FormatUnsupported)
	assert.Equal(t, "p-1", meta.Pending)

	back.LinkMeta(func(string) map[string]string {
		return map[string]string{"version": "not-a-number"}
	})

	_, found, err = core.Meta(t.Context(), "m")
	require.ErrorIs(t, err, store.ErrBadMeta)
	assert.True(t, found)
}
