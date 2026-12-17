//go:build !docker

package dynamodbstore_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	ownerA = "writer-a"
	ownerB = "writer-b"
)

var errInjected = errors.New("injected")

// unit is a store over a fake table, and the pauses it asked for.
type unit struct {
	fake  *fakeDynamo
	store *dynamodbstore.Store
}

func newUnit(t *testing.T) *unit {
	t.Helper()

	fake := newFake(dynamodbstore.RequiredActions())

	backend, err := dynamodbstore.New(fake, "segments")
	require.NoError(t, err)

	return &unit{fake: fake, store: backend}
}

// leaseOf is the lease of a token on a segment.
func leaseOf(name, token string) *store.Lease {
	return &store.Lease{Ref: refOf(name), Token: token, TTL: time.Minute}
}

// leased takes the lock of the segment for the token and returns the lease of its calls.
func (u *unit) leased(t *testing.T, name, token string) *store.Lease {
	t.Helper()

	held, err := u.store.Lock(instantCtx(t), refOf(name), token, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	return leaseOf(name, token)
}

func (u *unit) lock(name string) (string, string) {
	item := u.fake.get(dynamoproto.MetaPK(name), dynamoproto.SKMeta)

	return text(item[dynamoproto.AttrLockOwner]), text(item[dynamoproto.AttrLockExp])
}

func (u *unit) members(t *testing.T, name string) []string {
	t.Helper()

	var out []string

	require.NoError(t, u.store.Scan(instantCtx(t), refOf(name), func(ids []string) error {
		out = append(out, ids...)

		return nil
	}))

	return out
}

func (u *unit) writer(t *testing.T, opts ...segments.Option) *segments.Writer {
	t.Helper()

	opts = append([]segments.Option{segments.WithSwapShare(0)}, opts...)

	writer, err := segments.New(u.store, []segments.Definition{
		{Name: segSet, Mode: segments.ModeSnapshot, Layout: segments.LayoutSet},
		{Name: segKeys, Mode: segments.ModeLookup, Layout: segments.LayoutKeys},
	}, opts...)
	require.NoError(t, err)

	return writer
}

func expMillis(ttl time.Duration) string {
	return strconv.FormatInt(clock.Now().UnixMilli()+ttl.Milliseconds(), 10)
}

func TestNew(t *testing.T) {
	t.Parallel()

	fake := newFake(nil)

	tests := []struct {
		client  dynamodbstore.API
		name    string
		table   string
		wantErr error
	}{
		{name: "a client and a table", client: fake, table: "t"},
		{name: "no client", table: "t", wantErr: dynamodbstore.ErrNilClient},
		{name: "no table", client: fake, wantErr: dynamodbstore.ErrBadOptions},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend, err := dynamodbstore.New(tt.client, tt.table)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, backend)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, backend)
		})
	}
}

func TestStore_Lock(t *testing.T) {
	t.Parallel()

	type call struct {
		segment string
		token   string
		want    bool
	}

	tests := []struct {
		setup     func(f *fakeDynamo)
		name      string
		calls     []call
		wantOwner string
		wantExp   string
	}{
		{
			name: "taken when absent", calls: []call{{segKeys, ownerA, true}},
			wantOwner: ownerA, wantExp: expMillis(time.Minute),
		},
		{
			name: "refused at once while it is live", calls: []call{{segKeys, ownerA, true}, {segKeys, ownerB, false}},
			wantOwner: ownerA, wantExp: expMillis(time.Minute),
		},
		{
			name: "the same token renews", calls: []call{{segKeys, ownerA, true}, {segKeys, ownerA, true}},
			wantOwner: ownerA, wantExp: expMillis(time.Minute),
		},
		{
			name: "taken after it expired",
			setup: func(f *fakeDynamo) {
				f.put(attrsOf(dynamoproto.MetaPK(segKeys), dynamoproto.SKMeta, dynamoproto.AttrLockOwner, ownerA))
				f.items[dynamoproto.MetaPK(segKeys)+"\x00"+dynamoproto.SKMeta][dynamoproto.AttrLockExp] = numberOf(1)
			},
			calls: []call{{segKeys, ownerB, true}}, wantOwner: ownerB, wantExp: expMillis(time.Minute),
		},
		{
			name: "a second segment is never blocked", calls: []call{{segKeys, ownerA, true}, {segSet, ownerB, true}},
			wantOwner: ownerA, wantExp: expMillis(time.Minute),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			if tt.setup != nil {
				tt.setup(env.fake)
			}

			for _, c := range tt.calls {
				held, err := env.store.Lock(instantCtx(t), refOf(c.segment), c.token, time.Minute)
				require.NoError(t, err)
				assert.Equal(t, c.want, held, c.segment+" "+c.token)
			}

			owner, exp := env.lock(segKeys)
			assert.Equal(t, [2]string{tt.wantOwner, tt.wantExp}, [2]string{owner, exp})
		})
	}
}

func TestStore_Unlock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		holder    string
		by        string
		wantOwner string
	}{
		{name: "the owner releases", holder: ownerA, by: ownerA, wantOwner: ""},
		{name: "another token changes nothing", holder: ownerA, by: ownerB, wantOwner: ownerA},
		{name: "no lock is no error", holder: "", by: ownerB, wantOwner: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)

			if tt.holder != "" {
				held, err := env.store.Lock(instantCtx(t), refOf(segSet), tt.holder, time.Minute)
				require.NoError(t, err)
				require.True(t, held)
			}

			require.NoError(t, env.store.Unlock(instantCtx(t), refOf(segSet), tt.by))

			owner, _ := env.lock(segSet)
			assert.Equal(t, tt.wantOwner, owner)
		})
	}
}

// TestStore_Apply_lockMovesForward: the expiry of the lock moves forward with each batch (the clock moves between them).
func TestStore_Apply_lockMovesForward(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		env := newUnit(t)
		ref := refOf(segKeys)

		held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
		require.NoError(t, err)
		require.True(t, held)

		var seen []string

		env.fake.before = func(op string, _ int) error {
			if op == "BatchWriteItem" { // the renewal of this batch is done, its writes are not
				_, exp := env.lock(segKeys)
				seen = append(seen, exp)

				ctl.StepWall(10 * time.Second)
			}

			return nil
		}

		_, held, err = env.store.Apply(instantCtx(t), ref, &store.Change{
			Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a"}, {"b"}, {"c"}},
		})
		require.NoError(t, err)
		assert.True(t, held)

		base := clock.Now().UnixMilli() - 30_000 // the instant of the first read
		want := []string{
			strconv.FormatInt(base+60_000, 10), strconv.FormatInt(base+70_000, 10), strconv.FormatInt(base+80_000, 10),
		}
		assert.Equal(t, want, seen, "each batch pushed the expiry 10 seconds on")
	})
}

func TestStore_Apply_lockLost(t *testing.T) {
	t.Parallel()

	// a set writes one guarded transaction a batch (the second is the one that finds the lock taken), keys renew by an
	// update before each chunk (0: the lock, 1: before the first chunk, 2: before the second)
	type steal struct {
		op string
		at int
	}

	for name, stealAt := range map[string]steal{segSet: {"TransactWriteItems", 1}, segKeys: {"UpdateItem", 2}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(name)

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			env.fake.before = func(op string, nth int) error {
				if op == stealAt.op &&
					nth == stealAt.at { // the check before the second batch: another writer has the lock
					env.fake.put(
						attrsOf(dynamoproto.MetaPK(name), dynamoproto.SKMeta, dynamoproto.AttrLockOwner, ownerB),
					)
					env.fake.items[dynamoproto.MetaPK(name)+"\x00"+dynamoproto.SKMeta][dynamoproto.AttrLockExp] = numberOf(
						clock.Now().UnixMilli() + 60_000,
					)
				}

				return nil
			}

			total, held, err := env.store.Apply(instantCtx(t), ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a"}, {"b"}, {"c"}},
			})
			require.NoError(t, err)
			assert.Equal(t, [2]any{int64(1), false}, [2]any{total, held})
			assert.Equal(t, []string{"a"}, env.members(t, name), "nothing was written after the loss")
		})
	}
}

// TestWriter_lockLost: a writer whose lock is lost stops before its next member write with ErrLockLost, and writes
// nothing more: the new holder signals. The mark that it set stays, and the lock of the other writer is untouched.
func TestWriter_lockLost(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	writer := env.writer(t, segments.WithBatchSize(1), segments.WithConcurrency(1))

	env.fake.before = func(op string, nth int) error {
		if op == "UpdateItem" && nth == 3 { // the lock (0), the mark (1), the renewals before chunk one (2) and two (3)
			env.fake.items[dynamoproto.MetaPK(segKeys)+"\x00"+dynamoproto.SKMeta][dynamoproto.AttrLockOwner] = str(
				ownerB,
			)
		}

		return nil
	}

	_, err := writer.Add(instantCtx(t), segKeys, []string{"a", "b", "c"})
	require.ErrorIs(t, err, segments.ErrLockLost)
	require.ErrorIs(t, err, segments.ErrPartial)
	assert.Equal(t, []string{"a"}, env.members(t, segKeys), "no member was written after the loss")

	meta, _, err := env.store.Meta(instantCtx(t), redisproto.MetaKey("", segKeys))
	require.NoError(t, err)
	// a known loss writes nothing more: no signal, no record, and the mark stays for the next writer or a bump
	assert.Equal(t, int64(0), meta.Version)
	assert.NotEmpty(t, meta.Pending)

	owner, _ := env.lock(segKeys)
	assert.Equal(t, ownerB, owner)
}

func TestStore_Apply_unprocessed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		leaveWrites int
		leaveGets   int
		wantErr     error
		wantMembers int
		wantWaits   []time.Duration
	}{
		{name: "nothing left", wantMembers: 2},
		{
			name: "a write left once is asked again", leaveWrites: 1, wantMembers: 2,
			wantWaits: []time.Duration{50 * time.Millisecond},
		},
		{
			name:        "a write left for ever is never dropped silently",
			leaveWrites: 100,
			wantErr:     dynamodbstore.ErrUnprocessed,
			wantWaits: []time.Duration{
				50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond,
				800 * time.Millisecond, // six tries, five pauses: none after the last one
			},
		},
		{
			name: "a read left once is asked again", leaveGets: 1, wantMembers: 2,
			wantWaits: []time.Duration{50 * time.Millisecond},
		},
		{
			name:      "a read left for ever",
			leaveGets: 100,
			wantErr:   dynamodbstore.ErrUnprocessed,
			wantWaits: []time.Duration{
				50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond,
				800 * time.Millisecond, // six tries, five pauses: none after the last one
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(segKeys)

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			env.fake.leaveWrites, env.fake.leaveGets = tt.leaveWrites, tt.leaveGets

			waits := &recordedWaits{}

			_, _, err = env.store.Apply(waits.ctx(t), ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a", "b"}},
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantMembers, len(env.members(t, segKeys)))
			assert.Equal(t, tt.wantWaits, waits.got())
		})
	}
}

// TestWriter_unprocessed: a batch that stays unprocessed is an error, and the call announces (it cannot tell what was
// written).
func TestWriter_unprocessed(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	env.fake.leaveWrites = 100

	_, err := env.writer(t).Add(instantCtx(t), segKeys, []string{"a"})
	require.ErrorIs(t, err, dynamodbstore.ErrUnprocessed)
	require.ErrorIs(t, err, segments.ErrPartial)

	meta, _, err := env.store.Meta(instantCtx(t), redisproto.MetaKey("", segKeys))
	require.NoError(t, err)
	// no answer about the write: the call records the version only and leaves its mark for the next call to settle
	assert.Equal(t, int64(1), meta.Version)
	assert.NotEmpty(t, meta.Pending)
}

func TestStore_errors(t *testing.T) {
	t.Parallel()

	tooBig := &smithy.GenericAPIError{
		Code:    "ValidationException",
		Message: "Item size has exceeded the maximum allowed size",
	}
	throttled := &smithy.GenericAPIError{Code: "ThrottlingException", Message: "slow down"}

	tests := []struct {
		fail      func(op string, nth int) error
		call      func(env *unit) error
		name      string
		wantIs    error
		wantCode  string
		wantNoErr bool
	}{
		{
			name: "an item over its limit in a set update is ErrSetTooLarge",
			fail: func(op string, _ int) error { return failAt(op, "TransactWriteItems", 0, 0, tooBig) }, // the guarded write
			call: func(env *unit) error {
				_, _, err := env.store.Apply(context.Background(), refOf(segSet), &store.Change{
					Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a"}},
				})

				return err
			},
			wantIs: dynamoproto.ErrSetTooLarge,
		},
		{
			name: "an item over its limit in a replacement is ErrSetTooLarge",
			fail: func(op string, _ int) error { return failAt(op, "TransactWriteItems", 0, 0, tooBig) },
			call: func(env *unit) error {
				_, err := env.store.Replace(context.Background(), refOf(segSet), replacement(ownerA, "a"))

				return err
			},
			wantIs: dynamoproto.ErrSetTooLarge,
		},
		{
			name: "any other failure of a replacement may have changed something",
			fail: func(op string, _ int) error { return failAt(op, "TransactWriteItems", 0, 0, errInjected) },
			call: func(env *unit) error {
				_, err := env.store.Replace(context.Background(), refOf(segSet), replacement(ownerA, "a"))

				return err
			},
			wantIs: store.ErrMaybeChanged,
		},
		{
			name: "throttling passes through as the retryer left it",
			fail: func(op string, _ int) error { return failAt(op, "GetItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, _, err := env.store.Count(context.Background(), refOf(segSet), 0)

				return err
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed query of the index passes through",
			fail: func(op string, _ int) error { return failAt(op, "Query", 0, 0, throttled) },
			call: func(env *unit) error {
				return env.store.Scan(context.Background(), refOf(segKeys), func([]string) error { return nil })
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed lock call passes through",
			fail: func(op string, _ int) error { return failAt(op, "UpdateItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, err := env.store.Lock(context.Background(), refOf(segSet), ownerA, time.Minute)

				return err
			},
			wantCode: "ThrottlingException",
		},
		{
			name:     "a failed unlock passes through",
			fail:     func(op string, _ int) error { return failAt(op, "UpdateItem", 0, 0, throttled) },
			call:     func(env *unit) error { return env.store.Unlock(context.Background(), refOf(segSet), ownerA) },
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed announce passes through",
			fail: func(op string, _ int) error { return failAt(op, "TransactWriteItems", 0, 0, throttled) },
			call: func(env *unit) error {
				return env.store.Announce(context.Background(), leaseOf(segSet, ownerA), "k", "v")
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed pending mark passes through",
			fail: func(op string, _ int) error { return failAt(op, "UpdateItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, err := env.store.SetPending(
					context.Background(),
					leaseOf(segSet, ownerA),
					redisproto.MetaKey("", segSet),
					"id",
				)

				return err
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed clear of the mark passes through",
			fail: func(op string, _ int) error { return failAt(op, "UpdateItem", 0, 0, throttled) },
			call: func(env *unit) error {
				return env.store.ClearPending(
					context.Background(),
					leaseOf(segSet, ownerA),
					redisproto.MetaKey("", segSet),
					"id",
				)
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed write of the metadata passes through",
			fail: func(op string, _ int) error { return failAt(op, "UpdateItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, err := env.store.WriteMeta(
					context.Background(), leaseOf(segSet, ownerA), redisproto.MetaKey("", segSet), &store.MetaWrite{
						UpdatedAt: clock.Now(), Layout: store.LayoutSet, Mode: "snapshot",
					})

				return err
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed read of a version passes through",
			fail: func(op string, _ int) error { return failAt(op, "GetItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, _, err := env.store.Value(context.Background(), "k")

				return err
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed read of the metadata passes through",
			fail: func(op string, _ int) error { return failAt(op, "GetItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, _, err := env.store.Meta(context.Background(), redisproto.MetaKey("", segSet))

				return err
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed membership read passes through",
			fail: func(op string, _ int) error { return failAt(op, "BatchGetItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, err := env.store.Contains(context.Background(), refOf(segKeys), []string{"a"})

				return err
			},
			wantCode: "ThrottlingException",
		},
		{
			name: "a failed batch write passes through",
			fail: func(op string, _ int) error { return failAt(op, "BatchWriteItem", 0, 0, throttled) },
			call: func(env *unit) error {
				_, _, err := env.store.Apply(context.Background(), refOf(segKeys), &store.Change{
					Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a"}},
				})

				return err
			},
			wantCode: "ThrottlingException",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)

			// the calls that need the lock hold it first, before the failure is armed
			for _, name := range []string{segSet, segKeys} {
				_, err := env.store.Lock(instantCtx(t), refOf(name), ownerA, time.Minute)
				require.NoError(t, err)
			}

			env.fake.before = tt.fail

			err := tt.call(env)
			require.Error(t, err)

			if tt.wantIs != nil {
				require.ErrorIs(t, err, tt.wantIs)
			}

			if tt.wantCode != "" {
				var api smithy.APIError

				require.ErrorAs(t, err, &api)
				assert.Equal(t, tt.wantCode, api.ErrorCode())
			}
		})
	}
}

func failAt(op, target string, nth, want int, err error) error {
	if op == target && nth == want {
		return err
	}

	return nil
}

func replacement(token string, ids ...string) *store.Replacement {
	return &store.Replacement{
		Token: token, BatchSize: 100, TTL: time.Minute,
		IDs: func(yield func(string) bool) {
			for _, id := range ids {
				if !yield(id) {
					return
				}
			}
		},
	}
}

func TestStore_Apply_cancelledContext(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ctx, cancel := context.WithCancel(instantCtx(t))

	cancel()

	_, _, err := env.store.Apply(
		ctx,
		refOf(segSet),
		&store.Change{Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a"}}},
	)
	require.ErrorIs(t, err, context.Canceled)
}

func TestStore_Apply_refusals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		change  *store.Change
		name    string
		ref     *store.Ref
		wantErr error
	}{
		{
			name: "a life of zero", ref: refOf(segSet), wantErr: dynamodbstore.ErrBadOptions,
			change: &store.Change{Token: ownerA, Batches: [][]string{{"a"}}},
		},
		{
			name: "an empty id", ref: refOf(segSet), wantErr: dynamoproto.ErrEmptyID,
			change: &store.Change{Token: ownerA, TTL: time.Minute, Batches: [][]string{{""}}},
		},
		{
			name: "an id over the byte limit", ref: refOf(segKeys), wantErr: dynamoproto.ErrIDTooLong,
			change: &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{{strings.Repeat("x", dynamoproto.MaxIDBytes+1)}},
			},
		},
		{
			name: "a bad segment name", ref: &store.Ref{Name: ""}, wantErr: dynamoproto.ErrBadName,
			change: &store.Change{Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a"}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			_, _, err := env.store.Apply(instantCtx(t), tt.ref, tt.change)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

// TestStore_Apply_counts: the members that really changed are counted exactly, with repeats and ids that are there.
func TestStore_Apply_counts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		remove      bool
		seed        []string
		batches     [][]string
		wantChanged int64
		wantMembers []string
	}{
		{
			name: "set add with repeats and present ids", segment: segSet, seed: []string{"a"},
			batches: [][]string{{"a", "b", "b"}, {"c", "a", "b"}}, wantChanged: 2, wantMembers: []string{"a", "b", "c"},
		},
		{
			name: "set remove of present and absent ids", segment: segSet, remove: true, seed: []string{"a", "b"},
			batches: [][]string{{"a", "a", "z"}, {"a", "b"}}, wantChanged: 2, wantMembers: nil,
		},
		{
			name: "keys add with repeats and present ids", segment: segKeys, seed: []string{"a"},
			batches: [][]string{{"a", "b", "b"}, {"c", "a", "b"}}, wantChanged: 2, wantMembers: []string{"a", "b", "c"},
		},
		{
			name: "keys remove of present and absent ids", segment: segKeys, remove: true, seed: []string{"a", "b"},
			batches: [][]string{{"a", "a", "z"}, {"a", "b"}}, wantChanged: 2, wantMembers: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(tt.segment)

			_, _, err := env.store.Apply(instantCtx(t), ref, &store.Change{Token: ownerA, TTL: time.Minute})
			require.NoError(t, err)

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			_, _, err = env.store.Apply(instantCtx(t), ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{tt.seed},
			})
			require.NoError(t, err)

			changed, held, err := env.store.Apply(instantCtx(t), ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: tt.batches, Remove: tt.remove,
			})
			require.NoError(t, err)
			assert.True(t, held)
			assert.Equal(t, tt.wantChanged, changed)
			assert.ElementsMatch(t, tt.wantMembers, env.members(t, tt.segment))

			count, more, err := env.store.Count(instantCtx(t), ref, 0)
			require.NoError(t, err)
			assert.Equal(t, [2]any{int64(len(tt.wantMembers)), false}, [2]any{count, more})
		})
	}
}

func TestStore_Replace(t *testing.T) {
	t.Parallel()

	big := make([]string, 0, 20_000)
	for i := range 20_000 {
		big = append(big, "member-with-a-long-enough-id-"+strconv.Itoa(i))
	}

	tests := []struct {
		rep         *store.Replacement
		ref         *store.Ref
		holder      string
		name        string
		wantErr     error
		wantMembers []string
		wantOwner   string
	}{
		{
			name:        "a replacement",
			ref:         refOf(segSet),
			rep:         replacement(ownerA, "a", "b", "a"),
			holder:      ownerA,
			wantMembers: []string{"a", "b"},
		},
		{
			name: "the lock stays with its token", ref: refOf(segSet), rep: replacement(ownerA, "a"),
			holder: ownerA, wantMembers: []string{"a"},
		},
		{
			name: "a free lock is not taken for the token", ref: refOf(segSet), rep: replacement(ownerA, "a"),
			wantErr: store.ErrLockNotHeld,
		},
		{
			name: "another writer holds the lock", ref: refOf(segSet), rep: replacement(ownerA, "a"), holder: ownerB,
			wantErr: store.ErrLockNotHeld, wantOwner: ownerB,
		},
		{name: "no member", ref: refOf(segSet), rep: replacement(ownerA), wantErr: dynamodbstore.ErrEmptyReplacement},
		{
			name: "no member, allowed", ref: refOf(segSet), holder: ownerA,
			rep: &store.Replacement{Token: ownerA, TTL: time.Minute, AllowEmpty: true, IDs: replacement(ownerA).IDs},
		},
		{
			name:    "the keys layout",
			ref:     refOf(segKeys),
			rep:     replacement(ownerA, "a"),
			wantErr: store.ErrUnsupported,
		},
		{
			name: "a bad id", ref: refOf(segSet), rep: replacement(ownerA, ""), wantErr: dynamoproto.ErrEmptyID,
		},
		{
			name:    "too large",
			ref:     refOf(segSet),
			rep:     replacement(ownerA, big...),
			wantErr: dynamoproto.ErrSetTooLarge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)

			if tt.holder != "" {
				held, err := env.store.Lock(instantCtx(t), tt.ref, tt.holder, time.Minute)
				require.NoError(t, err)
				require.True(t, held)
			}

			writes, err := env.store.Replace(instantCtx(t), tt.ref, tt.rep)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Empty(t, env.members(t, segSet))

				owner, _ := env.lock(segSet)
				assert.Equal(t, tt.wantOwner, owner)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, int64(1), writes)
			assert.ElementsMatch(t, tt.wantMembers, env.members(t, segSet))

			owner, _ := env.lock(segSet)
			assert.Equal(t, ownerA, owner, "the lock stays with its token: the writer records the change under it")
		})
	}
}

func TestStore_Replace_tooLargeIsARefusal(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ids := make([]string, 0, 20_000)

	for i := range 20_000 {
		ids = append(ids, "member-with-a-long-enough-id-"+strconv.Itoa(i))
	}

	_, err := env.store.Replace(instantCtx(t), refOf(segSet), replacement(ownerA, ids...))
	require.ErrorIs(t, err, store.ErrRefused)
	assert.Zero(t, env.fake.count(dynamoproto.MetaPK(segSet)), "nothing was written")
}

func TestStore_Scan_pages(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ref := refOf(segKeys)
	env.fake.pageSize = 2

	held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, _, err = env.store.Apply(instantCtx(t), ref, &store.Change{
		Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a", "b", "c", "d", "e"}},
	})
	require.NoError(t, err)

	var pages [][]string

	require.NoError(t, env.store.Scan(instantCtx(t), ref, func(ids []string) error {
		pages = append(pages, ids)

		return nil
	}))
	assert.Equal(t, [][]string{{"a", "b"}, {"c", "d"}, {"e"}}, pages)

	err = env.store.Scan(instantCtx(t), ref, func([]string) error { return errInjected })
	require.ErrorIs(t, err, errInjected)

	tests := []struct {
		name      string
		limit     int
		wantCount int64
		wantMore  bool
	}{
		{name: "no limit counts all", limit: 0, wantCount: 5},
		{name: "a limit that is reached stops the count", limit: 3, wantCount: 4, wantMore: true},
		{name: "a limit above the count", limit: 50, wantCount: 5},
	}

	for _, tt := range tests {
		count, more, countErr := env.store.Count(instantCtx(t), ref, tt.limit)
		require.NoError(t, countErr, tt.name)
		assert.Equal(t, [2]any{tt.wantCount, tt.wantMore}, [2]any{count, more}, tt.name)
	}
}

func TestStore_Contains(t *testing.T) {
	t.Parallel()

	env := newUnit(t)

	for _, name := range []string{segSet, segKeys} {
		ref := refOf(name)

		held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
		require.NoError(t, err)
		require.True(t, held)

		_, _, err = env.store.Apply(instantCtx(t), ref, &store.Change{
			Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a", "c"}},
		})
		require.NoError(t, err)

		got, err := env.store.Contains(instantCtx(t), ref, []string{"a", "b", "c", "", "a"})
		require.NoError(t, err)
		assert.Equal(t, []bool{true, false, true, false, true}, got, name)

		none, err := env.store.Contains(instantCtx(t), ref, nil)
		require.NoError(t, err)
		assert.Empty(t, none)
	}
}

func TestStore_metadata(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ctx := instantCtx(t)
	key := redisproto.MetaKey("", segSet)

	_, found, err := env.store.Meta(ctx, key)
	require.NoError(t, err)
	assert.False(t, found, "nothing recorded")

	_, _, err = env.store.Meta(ctx, "not-a-meta-key")
	require.ErrorIs(t, err, dynamodbstore.ErrBadMetaName)

	lease := env.leased(t, segSet, ownerA)

	previous, err := env.store.SetPending(ctx, lease, key, "first")
	require.NoError(t, err)
	assert.Empty(t, previous)

	previous, err = env.store.SetPending(ctx, lease, key, "second")
	require.NoError(t, err)
	assert.Equal(t, "first", previous)

	require.NoError(t, env.store.ClearPending(ctx, lease, key, "first"), "a mark that is not the id stays")

	meta, found, err := env.store.Meta(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, [2]any{false, "second"}, [2]any{found, meta.Pending})

	// the record, with a clear of a mark that another writer replaced: the version rises, the mark stays
	version, err := env.store.WriteMeta(ctx, lease, key, &store.MetaWrite{
		UpdatedAt:    clock.Now(),
		Layout:       store.LayoutSet,
		Mode:         "snapshot",
		Members:      3,
		HasMembers:   true,
		ClearPending: "first",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), version)

	meta, found, err = env.store.Meta(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, [4]any{true, "second", int64(3), true}, [4]any{found, meta.Pending, meta.Members, meta.HasMembers})

	version, err = env.store.WriteMeta(ctx, lease, key, &store.MetaWrite{
		UpdatedAt: clock.Now(), Layout: store.LayoutSet, Mode: "snapshot", ClearPending: "second",
	})
	require.NoError(t, err)

	meta, _, err = env.store.Meta(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, [4]any{int64(2), "", false, int64(2)}, [4]any{version, meta.Pending, meta.HasMembers, meta.Version})

	for _, bad := range []string{"x", "x}:meta", "{}:meta", "{" + strings.Repeat("n", 200) + "}:meta"} {
		_, err = env.store.SetPending(ctx, lease, bad, "id")
		require.ErrorIs(t, err, dynamodbstore.ErrBadMetaName, bad)

		err = env.store.ClearPending(ctx, lease, bad, "id")
		require.ErrorIs(t, err, dynamodbstore.ErrBadMetaName, bad)

		_, err = env.store.WriteMeta(ctx, lease, bad, &store.MetaWrite{})
		require.ErrorIs(t, err, dynamodbstore.ErrBadMetaName, bad)
	}
}

func TestStore_WriteMeta_countsTheSet(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ref := refOf(segSet)

	held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	_, _, err = env.store.Apply(
		instantCtx(t),
		ref,
		&store.Change{Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a", "b"}}},
	)
	require.NoError(t, err)

	_, err = env.store.WriteMeta(
		instantCtx(t),
		leaseOf(segSet, ownerA),
		redisproto.MetaKey("", segSet),
		&store.MetaWrite{
			UpdatedAt: clock.Now(), Layout: store.LayoutSet, Mode: "snapshot", CountSet: ref,
		},
	)
	require.NoError(t, err)

	meta, _, err := env.store.Meta(instantCtx(t), redisproto.MetaKey("", segSet))
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(2), true}, [2]any{meta.Members, meta.HasMembers})
}

func TestStore_Value_Announce(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ctx := instantCtx(t)

	_, found, err := env.store.Value(ctx, "ver")
	require.NoError(t, err)
	assert.False(t, found)

	require.NoError(t, env.store.Announce(ctx, env.leased(t, segSet, ownerA), "ver", "v1"))

	value, found, err := env.store.Value(ctx, "ver")
	require.NoError(t, err)
	assert.Equal(t, [2]any{"v1", true}, [2]any{value, found})

	env.fake.put(attrsOf("num", dynamoproto.SKMeta))
	env.fake.items["num\x00"+dynamoproto.SKMeta][dynamoproto.AttrVersion] = numberOf(7)

	value, found, err = env.store.Value(ctx, "num")
	require.NoError(t, err)
	assert.Equal(t, [2]any{"7", true}, [2]any{value, found})
}

// TestStore_repairsAVersionThatIsText: a version attribute that is a string is rewritten by one bump.
func TestStore_repairsAVersionThatIsText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		stored      string
		wantVersion int64
	}{
		{name: "a number as text counts on", stored: "5", wantVersion: 6},
		{name: "text that is no number restarts", stored: "xx", wantVersion: 1},
		{name: "more than 15 digits restarts", stored: "1234567890123456", wantVersion: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			key := redisproto.MetaKey("", segSet)

			env.fake.put(attrsOf(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta, dynamoproto.AttrVersion, tt.stored))

			lease := env.leased(t, segSet, ownerA)

			version, err := env.store.WriteMeta(instantCtx(t), lease, key, &store.MetaWrite{
				UpdatedAt: clock.Now(), Layout: store.LayoutSet, Mode: "snapshot",
			})
			require.NoError(t, err)
			assert.Equal(t, tt.wantVersion, version)

			_, _, err = env.store.Meta(instantCtx(t), key)
			require.NoError(t, err)
		})
	}
}

func TestStore_Meta_damaged(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	env.fake.put(attrsOf(dynamoproto.MetaPK(segSet), dynamoproto.SKMeta, dynamoproto.AttrVersion, "xx"))

	_, _, err := env.store.Meta(instantCtx(t), redisproto.MetaKey("", segSet))
	require.ErrorIs(t, err, store.ErrBadMeta)
}

// TestWriter_normalizesIDs: ids go through the same normalisation as the relay's lookups before they are written.
func TestWriter_normalizesIDs(t *testing.T) {
	t.Parallel()

	for _, name := range []string{segSet, segKeys} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			writer := env.writer(t, segments.WithNormalize(segments.NormalizeTrimLower))

			_, err := writer.Add(instantCtx(t), name, []string{"  ABC ", "abc", "Def"})
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{"abc", "def"}, env.members(t, name))

			found, err := writer.Contains(instantCtx(t), name, " ABC", "zzz")
			require.NoError(t, err)
			assert.Equal(t, []bool{true, false}, found)
		})
	}
}

// TestWriter_idsAtTheByteLimit: an id of exactly the limit is a member, one byte more is rejected and counted.
func TestWriter_idsAtTheByteLimit(t *testing.T) {
	t.Parallel()

	for _, name := range []string{segSet, segKeys} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			limit := dynamoproto.MaxIDBytes
			if name == segKeys {
				limit = dynamoproto.MaxIndexedIDBytes // the id is also the sort key of the index
			}

			writer := env.writer(t, segments.WithMaxIDBytes(limit))
			longest := strings.Repeat("x", limit)

			_, err := writer.Add(instantCtx(t), name, []string{longest})
			require.NoError(t, err)
			assert.Equal(t, []string{longest}, env.members(t, name))

			rep, err := writer.Add(instantCtx(t), name, []string{longest + "y"})
			require.NoError(t, err)
			assert.Equal(
				t,
				[2]int64{1, 0},
				[2]int64{rep.Rejected.TooLong, rep.Added},
				"counted as too long, not written",
			)
			assert.Len(t, env.members(t, name), 1)
		})
	}
}

// TestStore_refusesWhatTheWriterPolicyDoesNotAllow: the fake answers AccessDenied for every call outside the documented
// list of IAM actions, so a workflow that passes with the list is the proof that the list is enough; with one action
// less, the workflow that needs it fails.
func TestStore_refusesWhatTheWriterPolicyDoesNotAllow(t *testing.T) {
	t.Parallel()

	workflow := func(t *testing.T, env *unit) error {
		t.Helper()

		writer := env.writer(t, segments.WithSwapShare(segments.DefaultSwapShare))
		ctx := context.Background()

		for _, name := range []string{segSet, segKeys} {
			_, err := writer.Add(ctx, name, []string{"a", "b"})
			if err != nil {
				return err
			}

			_, err = writer.Remove(ctx, name, []string{"a"})
			if err != nil {
				return err
			}

			_, err = writer.Contains(ctx, name, "a")
			if err != nil {
				return err
			}

			_, err = writer.Stat(ctx, name)
			if err != nil {
				return err
			}
		}

		_, err := writer.Set(ctx, segSet, []string{"x", "y", "z"})

		return err
	}

	require.NoError(t, workflow(t, newUnit(t)), "the documented list is enough")

	for _, action := range dynamodbstore.RequiredActions() {
		t.Run(action, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			env.fake.allowed[action] = false

			var api smithy.APIError

			require.ErrorAs(t, workflow(t, env), &api)
			assert.Equal(t, "AccessDeniedException", api.ErrorCode(), "the list holds no action that is not needed")
		})
	}
}

// TestStore_lockEndsAtItsInstant: a lock is live while its end is after now. At the exact instant it is over, as a key
// with no time left is on Valkey and in the memory store, and one millisecond before it is live.
func TestStore_lockEndsAtItsInstant(t *testing.T) {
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
			ref := refOf(segSet)

			take, renew := newUnit(t), newUnit(t)

			for _, env := range []*unit{take, renew} {
				held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
				require.NoError(t, err, tt.name)
				require.True(t, held, tt.name)
			}

			ctl.StepWall(tt.step)

			taken, err := take.store.Lock(instantCtx(t), ref, ownerB, time.Minute)
			require.NoError(t, err, tt.name)
			assert.Equal(t, tt.wantTaken, taken, tt.name+": another writer takes the lock")
			assert.Equal(t, tt.wantRenew, renew.store.Renew(instantCtx(t), ref, ownerA, time.Minute) == nil,
				tt.name+": the owner renews the lock")

			ctl.StepWall(-tt.step)
		}
	})
}

// recordedWaits notes the pauses of a call, which end at once.
type recordedWaits struct {
	mu   sync.Mutex
	list []time.Duration
}

func (r *recordedWaits) ctx(t *testing.T) context.Context {
	t.Helper()

	return segmentstest.WithWait(t.Context(), func(_ context.Context, delay time.Duration) error {
		r.mu.Lock()
		defer r.mu.Unlock()

		r.list = append(r.list, delay)

		return nil
	})
}

func (r *recordedWaits) got() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]time.Duration(nil), r.list...)
}

// TestStore_Put: the store has no write without a lock, so a streamed write is refused and nothing is written.
func TestStore_Put(t *testing.T) {
	t.Parallel()

	for _, remove := range []bool{false, true} {
		t.Run("remove="+strconv.FormatBool(remove), func(t *testing.T) {
			t.Parallel()

			u := newUnit(t)

			write := u.store.Add
			if remove {
				write = u.store.Remove
			}

			changed, err := write(t.Context(), &store.Ref{Name: "vip", Key: "vip", Layout: store.LayoutSet},
				[]string{"a"})
			require.ErrorIs(t, err, store.ErrNoUnlockedWrite)
			assert.Zero(t, changed)
		})
	}
}

// TestStore_AddStream_refused: the store cannot write without a lock, so the streamed add says so and is not a partial
// write: nothing was sent, nothing is announced.
func TestStore_AddStream_refused(t *testing.T) {
	t.Parallel()

	u := newUnit(t)

	rep, err := u.writer(t).AddStream(instantCtx(t), segSet, func(yield func(string, error) bool) { yield("a", nil) })
	require.ErrorIs(t, err, store.ErrNoUnlockedWrite)
	require.NotErrorIs(t, err, segments.ErrPartial)
	assert.Zero(t, rep.Added)
	assert.Empty(t, u.members(t, segSet))
}

// TestStore_Concurrency: the store asks for one batch at a time, because batches that run together can conflict and
// count a repeated member twice.
func TestStore_Concurrency(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 1, newUnit(t).store.Concurrency())
}
