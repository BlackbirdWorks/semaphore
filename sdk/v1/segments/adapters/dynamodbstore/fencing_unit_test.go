//go:build !docker

package dynamodbstore_test

import (
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// tickSource is a slow input: each record moves the clock by step, then onRead runs.
type tickSource struct {
	tick   func(time.Duration)
	onRead func()
	ids    []string
	step   time.Duration
}

// idsOfLen makes n distinct ids of exactly 20 bytes.
func idsOfLen(from, n int) []string {
	out := make([]string, 0, n)

	for i := from; i < from+n; i++ {
		out = append(out, fmt.Sprintf("m%019d", i))
	}

	return out
}

func countOf(env *unit, op string) int {
	total := 0

	for _, call := range env.fake.operations() {
		if call == op {
			total++
		}
	}

	return total
}

// TestStore_Apply_renewsBeforeEveryChunk: BatchWriteItem takes no condition, so the lock is renewed by a conditional
// update right before each request of 25: one for each chunk.
func TestStore_Apply_renewsBeforeEveryChunk(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		ids              int
		wantUpdates      int
		wantBatchWrites  int
		wantLockBeforeIO bool
	}{
		{name: "one chunk", ids: 25, wantUpdates: 2, wantBatchWrites: 1},
		{name: "two chunks", ids: 26, wantUpdates: 3, wantBatchWrites: 2},
		{name: "three chunks", ids: 60, wantUpdates: 4, wantBatchWrites: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(segKeys)

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute) // update 1
			require.NoError(t, err)
			require.True(t, held)

			total, held, err := env.store.Apply(instantCtx(t), ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{idsOfLen(0, tt.ids)},
			})
			require.NoError(t, err)

			assert.Equal(t, [2]any{int64(tt.ids), true}, [2]any{total, held})
			assert.Equal(
				t,
				tt.wantUpdates,
				countOf(env, opUpdate),
				"the lock, then one renewal right before each request",
			)
			assert.Equal(t, tt.wantBatchWrites, countOf(env, "BatchWriteItem"))
		})
	}
}

// TestStore_Apply_lockTakenBetweenChunks: another writer takes the lock after the first chunk: no further chunk is
// sent.
func TestStore_Apply_lockTakenBetweenChunks(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ref := refOf(segKeys)

	held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute) // update nth 0
	require.NoError(t, err)
	require.True(t, held)

	env.fake.before = func(op string, nth int) error {
		if op == opUpdate && nth == 2 { // 0: the lock, 1: the renewal before chunk one, 2: before chunk two
			item := env.fake.items[dynamoproto.MetaPK(segKeys)+"\x00"+dynamoproto.SKMeta]
			item[dynamoproto.AttrLockOwner] = str(ownerB)
		}

		return nil
	}

	total, held, err := env.store.Apply(instantCtx(t), ref, &store.Change{
		Token: ownerA, TTL: time.Minute, Batches: [][]string{idsOfLen(0, 60)},
	})
	require.NoError(t, err)

	assert.Equal(t, [2]any{int64(25), false}, [2]any{total, held})
	assert.Equal(t, 1, countOf(env, "BatchWriteItem"), "no request is sent after the lock was lost")
	assert.Len(t, env.members(t, segKeys), 25)
}

// TestWriter_sizeRule: the size of a set segment is judged once, on the final list, before the first write.
func TestWriter_sizeRule(t *testing.T) {
	t.Parallel()

	overhead := dynamoproto.SetItemBytes(segSet, nil)
	fits := (dynamoproto.MaxItemBytes - 1024 - overhead) / 20 // the most 20-byte ids that the estimate accepts

	tests := []struct {
		wantErr     error
		call        func(t *testing.T, env *unit) error
		name        string
		wantMembers int
		wantVersion int64
		wantNoErr   bool
		wantPartial bool
	}{
		{
			name: "a list that fits only after its removes is accepted",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(instantCtx(t), segSet, idsOfLen(0, 19000))
				require.NoError(t, err)

				_, err = env.writer(t).Set(instantCtx(t), segSet, idsOfLen(1500, 19000)) // 1,500 out, 1,500 in

				return wrapErr("set", err)
			},
			wantNoErr: true, wantMembers: 19000, wantVersion: 2,
		},
		{
			name: "a list of 40000 ids is refused with nothing written",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(instantCtx(t), segSet, idsOfLen(0, 40000))

				return wrapErr("set", err)
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantMembers: 0, wantVersion: 0,
		},
		{
			name: "the largest list by the estimate is accepted by the service rule",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(instantCtx(t), segSet, idsOfLen(0, fits))

				return wrapErr("set", err)
			},
			wantNoErr: true, wantMembers: fits, wantVersion: 1,
		},
		{
			name: "one id more than the estimate allows is refused",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Set(instantCtx(t), segSet, idsOfLen(0, fits+1))

				return wrapErr("set", err)
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantMembers: 0, wantVersion: 0,
		},
		{
			name: "an in-memory add that crosses the limit is refused whole with nothing written",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Add(instantCtx(t), segSet, idsOfLen(0, 40000))

				return wrapErr("add", err)
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantMembers: 0, wantVersion: 0,
		},
		{
			name: "an in-memory add that crosses the limit on a segment that holds members leaves them as they were",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t).Add(instantCtx(t), segSet, idsOfLen(0, 10000))
				require.NoError(t, err)

				_, err = env.writer(t).Add(instantCtx(t), segSet, idsOfLen(10000, 40000))

				return wrapErr("add", err)
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantMembers: 10000, wantVersion: 1,
		},
		{
			name: "a streamed add that crosses the limit midway stops before the batch and tells what landed",
			call: func(t *testing.T, env *unit) error {
				t.Helper()

				_, err := env.writer(t, segments.WithBatchSize(16000), segments.WithConcurrency(1)).AddFrom(
					instantCtx(t), segSet, list(idsOfLen(0, 40000)))

				return wrapErr("addfrom", err)
			},
			wantErr: dynamoproto.ErrSetTooLarge, wantPartial: true, wantMembers: 16000, wantVersion: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			err := tt.call(t, env)

			if tt.wantNoErr {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, tt.wantPartial, errors.Is(err, segments.ErrPartial))
			}

			assert.Len(t, env.members(t, segSet), tt.wantMembers)

			meta, _, metaErr := env.store.Meta(instantCtx(t), redisproto.MetaKey("", segSet))
			require.NoError(t, metaErr)
			assert.Equal(t, tt.wantVersion, meta.Version)

			if !tt.wantNoErr {
				assert.Empty(t, meta.Pending, "the mark is ended")
			}
		})
	}
}

// TestWriter_indexedIDLimit: an id over 1024 bytes cannot be the sort key of the index: the keys layout refuses it
// before any write, while the set layout (no index) takes it.
func TestWriter_indexedIDLimit(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", dynamoproto.MaxIndexedIDBytes+1)

	tests := []struct {
		wantErr     error
		name        string
		segment     string
		wantMembers int
	}{
		{name: "keys refuses", segment: segKeys, wantErr: dynamoproto.ErrIDTooLong, wantMembers: 0},
		{name: "set takes it", segment: segSet, wantMembers: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			writer := env.writer(t, segments.WithMaxIDBytes(dynamoproto.MaxIDBytes))

			for _, call := range []func() error{
				func() error {
					_, err := writer.Set(instantCtx(t), tt.segment, []string{"ok", long})

					return wrapErr("set", err)
				},
				func() error {
					_, err := writer.Add(instantCtx(t), tt.segment, []string{long})

					return wrapErr("add", err)
				},
			} {
				err := call()
				if tt.wantErr == nil {
					require.NoError(t, err)

					continue
				}

				require.ErrorIs(t, err, tt.wantErr)
				require.NotErrorIs(t, err, segments.ErrPartial)
			}

			assert.Zero(t, countOf(env, "BatchWriteItem")*btoi(tt.wantErr != nil), "nothing was sent")
			assert.Len(t, env.members(t, tt.segment), tt.wantMembers+btoi(tt.wantErr == nil))
		})
	}
}

func btoi(on bool) int {
	if on {
		return 1
	}

	return 0
}

// TestStore_sizeMessages: the exception type and one of the documented phrases make ErrSetTooLarge, on an update, a
// put in a batch or a transaction; the type alone, or a phrase on another type, does not.
func TestStore_sizeMessages(t *testing.T) {
	t.Parallel()

	api := func(code, message string) error { return &smithy.GenericAPIError{Code: code, Message: message} }

	tests := []struct {
		fail     error
		name     string
		op       string
		wantBig  bool
		viaApply bool
	}{
		{
			name:     "update phrase",
			op:       opTransact,
			viaApply: true,
			fail: api(
				"ValidationException",
				"Item size to update has exceeded the maximum allowed size",
			),
			wantBig: true,
		},
		{
			name: "put phrase", op: opTransact, viaApply: true,
			fail: api("ValidationException", "Item size has exceeded the maximum allowed size"), wantBig: true,
		},
		{
			name:     "other validation",
			op:       opTransact,
			viaApply: true,
			fail:     api("ValidationException", "bad expression"),
		},
		{
			name: "phrase on another type", op: opTransact, viaApply: true,
			fail: api("InternalServerError", "Item size has exceeded the maximum allowed size"),
		},
		{
			name:    "transaction item validation",
			op:      opTransact,
			wantBig: true,
			fail: &types.TransactionCanceledException{
				CancellationReasons: []types.CancellationReason{
					{Code: aws.String("None")},
					{
						Code:    aws.String("ValidationError"),
						Message: aws.String("Item size has exceeded the maximum allowed size"),
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(segSet)

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			env.fake.before = func(op string, _ int) error {
				if op == tt.op {
					return tt.fail
				}

				return nil
			}

			if tt.viaApply {
				_, _, err = env.store.Apply(instantCtx(t), ref, &store.Change{
					Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a"}},
				})
			} else {
				_, err = env.store.Replace(instantCtx(t), ref, &store.Replacement{
					Token: ownerA, TTL: time.Minute, BatchSize: 10, IDs: slices.Values([]string{"a"}),
				})
			}

			require.Error(t, err)
			assert.Equal(t, tt.wantBig, errors.Is(err, dynamoproto.ErrSetTooLarge))
		})
	}
}

// TestWriter_replaceLockTakenOver: the transaction that swaps a set finds the lock held by another writer: the call
// reports the lock as lost (the conflict exit of the CLI), not a plain error.
func TestWriter_replaceLockTakenOver(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	env.fake.before = func(op string, _ int) error {
		if op == opTransact {
			item := env.fake.items[dynamoproto.MetaPK(segSet)+"\x00"+dynamoproto.SKMeta]
			item[dynamoproto.AttrLockOwner] = str(ownerB)
			item[dynamoproto.AttrLockExp] = numberOf(clock.Now().UnixMilli() + 60_000)
		}

		return nil
	}

	_, err := env.writer(t, segments.WithSwapShare(segments.DefaultSwapShare)).
		Set(instantCtx(t), segSet, []string{"a", "b"})

	require.ErrorIs(t, err, segments.ErrLockLost)
	assert.Empty(t, env.members(t, segSet), "nothing was swapped")
}

// TestWriter_lostLockLeavesTheNewHoldersRecord: a writer that lost the lock writes nothing to the record: layout, mode,
// count and version are the new holder's, who signals.
func TestWriter_lostLockLeavesTheNewHoldersRecord(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	writer := env.writer(t, segments.WithBatchSize(1), segments.WithConcurrency(1))

	env.fake.before = func(op string, nth int) error {
		if op == opUpdate && nth == 3 {
			item := env.fake.items[dynamoproto.MetaPK(segKeys)+"\x00"+dynamoproto.SKMeta]
			item[dynamoproto.AttrLockOwner] = str(ownerB)
			item[dynamoproto.AttrLockExp] = numberOf(clock.Now().UnixMilli() + 60_000)
			item[dynamoproto.AttrLayout] = str("owner-layout")
			item[dynamoproto.AttrMode] = str("owner-mode")
			item[dynamoproto.AttrMembers] = numberOf(77)
			item[dynamoproto.AttrVersion] = numberOf(5)
		}

		return nil
	}

	_, err := writer.Add(instantCtx(t), segKeys, []string{"a", "b", "c"})
	require.ErrorIs(t, err, segments.ErrLockLost)

	item := env.fake.get(dynamoproto.MetaPK(segKeys), dynamoproto.SKMeta)

	assert.Equal(t, "owner-layout", text(item[dynamoproto.AttrLayout]))
	assert.Equal(t, "owner-mode", text(item[dynamoproto.AttrMode]))
	assert.Equal(t, "77", text(item[dynamoproto.AttrMembers]))
	assert.Equal(t, "5", text(item[dynamoproto.AttrVersion]), "a known loss writes nothing, not even the version")
	assert.Equal(t, ownerB, text(item[dynamoproto.AttrLockOwner]), "the new holder's lock is untouched")
}

// TestWriter_streamingKeepsTheLock: the same row as for the in-memory store, on the table: a 100 s read keeps the lock
// by renewing it and a second writer is refused throughout; a stall of 100 s in one read loses it.
func TestWriter_streamingKeepsTheLock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		env := newUnit(t)
		ticks := make(chan time.Time)
		driven := segmentstest.WithTicker(instantCtx(t), func(time.Duration) (<-chan time.Time, func()) {
			return ticks, func() {}
		})
		writer := env.writer(t, segments.WithLockTTL(time.Minute))
		rival := env.writer(t, segments.WithLockTTL(time.Minute))

		// a step of the clock is followed by two ticks of the keeper: the second is taken only when the renewal of the
		// first has ended
		tick := func(d time.Duration) {
			ctl.StepElapsed(d)
			ctl.StepWall(d)

			if d < time.Minute {
				ticks <- time.Time{}

				ticks <- time.Time{}
			}
		}

		var refused int

		src := &tickSource{ids: []string{"a", "b", "c", "d"}, tick: tick, step: 25 * time.Second}
		src.onRead = func() {
			_, err := rival.Add(instantCtx(t), segKeys, []string{"x"})
			if errors.Is(err, segments.ErrWriterRunning) {
				refused++
			}
		}

		_, err := writer.AddFrom(driven, segKeys, stream(src))
		require.NoError(t, err)
		assert.Equal(t, 4, refused, "refused at every step of the 100 s read")

		// the mirror: one read that stalls past the life of the lock; a rival takes it and keeps it
		var took bool

		stall := &tickSource{ids: []string{"e", "f"}, tick: tick, step: 100 * time.Second}
		stall.onRead = func() {
			if took {
				return
			}

			held, lockErr := env.store.Lock(instantCtx(t), refOf(segKeys), ownerB, time.Minute)
			assert.NoError(t, lockErr)

			took = held
		}

		_, err = writer.AddFrom(driven, segKeys, stream(stall))

		require.True(t, took)
		require.ErrorIs(t, err, segments.ErrLockLost)
	})
}

func (s *tickSource) Next() (segmentadmin.Record, error) {
	if len(s.ids) == 0 {
		return segmentadmin.Record{}, io.EOF
	}

	s.tick(s.step)
	s.onRead()

	id := s.ids[0]
	s.ids = s.ids[1:]

	return segmentadmin.Record{ID: id}, nil
}

// stream gives a tickSource as the stream that the streaming calls take.
func stream(src *tickSource) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for {
			rec, err := src.Next()
			if errors.Is(err, io.EOF) {
				return
			}

			if !yield(rec.ID, err) {
				return
			}
		}
	}
}

// list gives ids as the stream that the streaming calls take.
func list(ids []string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for _, id := range ids {
			if !yield(id, nil) {
				return
			}
		}
	}
}
