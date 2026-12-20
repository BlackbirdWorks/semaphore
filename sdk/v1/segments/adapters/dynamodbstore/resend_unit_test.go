//go:build !docker

package dynamodbstore_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	opWrite = "BatchWriteItem"
	opRead  = "BatchGetItem"

	// chunkIDs is one full request of the keys layout plus a short one.
	chunkIDs = 30
)

// memberIDs are n distinct ids.
func memberIDs(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "m" + strconv.Itoa(i)
	}

	return out
}

// loseLockAtResend arms the fake for two chunks: the second BatchWriteItem (the short chunk) comes back unprocessed,
// and the renewal that precedes its resend finds the lock another writer's. It returns how many requests were sent.
func (u *unit) loseLockAtResend(name string) *int {
	writes := new(int)
	stolen := false

	u.fake.before = func(operation string, _ int) error {
		switch {
		case operation == opWrite:
			*writes++

			if *writes == 2 {
				u.fake.leaveWrites = 1
			}
		case operation == opUpdate && *writes == 2 && !stolen:
			stolen = true

			u.fake.items[dynamoproto.MetaPK(name)+"\x00"+dynamoproto.SKMeta][dynamoproto.AttrLockOwner] = str(ownerB)
		}

		return nil
	}

	return writes
}

// TestStore_Apply_renewsBeforeEveryResend: the keys layout cannot condition a BatchWriteItem, so the lock is renewed
// right before EVERY request of a chunk, the first and each resend of what came back unprocessed.
func TestStore_Apply_renewsBeforeEveryResend(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		resends     int
		wantRenewed int
	}{
		{name: "no resend", resends: 0, wantRenewed: 1},
		{name: "one resend", resends: 1, wantRenewed: 2},
		{name: "three resends", resends: 3, wantRenewed: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(segKeys)

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			before := len(env.fake.operations())
			env.fake.leaveWrites = tt.resends

			waits := &recordedWaits{}

			total, held, err := env.store.Apply(waits.ctx(t), ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a", "b"}},
			})
			require.NoError(t, err)
			assert.Equal(t, [2]any{int64(2), true}, [2]any{total, held})

			want := []string{opRead}
			for range tt.wantRenewed {
				want = append(want, opUpdate, opWrite)
			}

			assert.Equal(t, want, env.fake.operations()[before:], "one renewal immediately before each request")
			assert.Len(t, waits.got(), tt.resends, "one pause for each resend")
		})
	}
}

// TestStore_Apply_lockLostBetweenResends: a lock that is gone when the renewal before a resend runs stops the call
// before that request. The chunks that were confirmed are counted, the chunk in flight is not.
func TestStore_Apply_lockLostBetweenResends(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	ref := refOf(segKeys)

	held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
	require.NoError(t, err)
	require.True(t, held)

	before := len(env.fake.operations())

	env.loseLockAtResend(segKeys)

	total, held, err := env.store.Apply(instantCtx(t), ref, &store.Change{
		Token: ownerA, TTL: time.Minute, Batches: [][]string{memberIDs(chunkIDs)},
	})
	require.NoError(t, err)
	assert.Equal(t, [2]any{int64(25), false}, [2]any{total, held})

	ops := env.fake.operations()[before:]
	assert.Equal(
		t,
		[]string{opRead, opUpdate, opWrite, opUpdate, opWrite, opUpdate, opUpdate},
		ops,
		"the renewal before the resend (a refused one is asked again, without extension) is the last operation: "+
			"no write follows it",
	)
	assert.Len(t, env.members(t, segKeys), 25, "the chunk whose resend was refused wrote nothing")

	owner, _ := env.lock(segKeys)
	assert.Equal(t, ownerB, owner)
}

// TestWriter_lockLostBetweenResends: the writer reports the loss as ErrLockLost inside ErrPartial, with the part that
// was confirmed counted, and sends nothing more.
func TestWriter_lockLostBetweenResends(t *testing.T) {
	t.Parallel()

	env := newUnit(t)
	writes := env.loseLockAtResend(segKeys)

	_, err := env.writer(t).Add(instantCtx(t), segKeys, memberIDs(chunkIDs))
	require.ErrorIs(t, err, segments.ErrLockLost)
	require.ErrorIs(t, err, segments.ErrPartial)
	require.ErrorContains(t, err, "25 added and 0 removed were confirmed")
	assert.Len(t, env.members(t, segKeys), 25)
	assert.Equal(t, 2, *writes, "no request after the lost renewal")
}
