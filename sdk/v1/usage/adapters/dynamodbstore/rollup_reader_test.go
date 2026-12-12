package dynamodbstore_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

// beforeWrites runs a function just before the first write of the shard aggregates, as another region or another
// writer would act between the reads of a fold and the arrival of its aggregates.
type beforeWrites struct {
	*ddbglobal.Client

	act func()
}

func (b beforeWrites) BatchWriteItem(
	ctx context.Context, input *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	b.act()

	out, err := b.Client.BatchWriteItem(ctx, input, opts...)
	if err != nil {
		return nil, fmt.Errorf("batch write: %w", err)
	}

	return out, nil
}

// slowWrites moves the clock on every write, as a fold that takes a long time does.
type slowWrites struct {
	*ddbglobal.Client

	table *ddbglobal.Table
}

func (s slowWrites) BatchWriteItem(
	ctx context.Context, input *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	out, err := s.Client.BatchWriteItem(ctx, input, opts...)
	s.table.Advance(7 * time.Minute)

	if err != nil {
		return nil, fmt.Errorf("batch write: %w", err)
	}

	return out, nil
}

var (
	_ dynamodbstore.RollUpClient = beforeWrites{}
	_ dynamodbstore.RollUpClient = slowWrites{}
)

// packedWith puts the totals of one writer in the hour of the tests with an expiry of the caller.
func (w *rollWorld) packedWith(t *testing.T, writer string, totals map[string]int64, expire time.Time) {
	t.Helper()

	for flag, total := range totals {
		w.put(t, map[string]types.AttributeValue{
			dynamoschema.AttrPK: sattr(dynamoschema.HourPK(rollSet, rollHour(), dynamoschema.Shard(flag))),
			dynamoschema.AttrSK: sattr(writer),
			dynamoschema.AttrCounts: &types.AttributeValueMemberM{
				Value: map[string]types.AttributeValue{flag: nattr(total)},
			},
			dynamoschema.AttrVersion: nattr(1), dynamoschema.AttrExp: nattr(expire.Unix()),
		})
	}
}

// The marker does not depend on the packed items: an empty bucket, and a bucket whose items have expired, keep a
// marker that readers and the next rounds see.
func TestRoller_RollUp_MarkerOutlivesThePackedItems(t *testing.T) {
	t.Parallel()

	tests := []struct {
		packed    map[string]int64
		wantFlags map[string]int64
		name      string
		retention time.Duration
	}{
		{name: "an empty bucket", wantFlags: map[string]int64{}},
		{
			name: "packed items that expired before the final pass", packed: map[string]int64{rollFlag: 3},
			retention: 24 * time.Hour, wantFlags: map[string]int64{rollFlag: 3},
		},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			w := newRollWorld()
			roller := w.roller(t, w.client)

			if row.packed != nil {
				w.packedWith(t, "w1", row.packed, rollEnd().Add(row.retention))
			}

			w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

			_, err := roller.RollUp(t.Context(), w.window())
			require.NoError(t, err)

			w.table.Advance(5 * time.Second)

			marker := markerOf(t, roller)
			assert.True(t, marker.Found, "the marker is alive seconds after the fold")

			w.advanceTo(dynamoschema.ConfirmPassAt(rollEnd()).Add(time.Minute))

			report, err := roller.RollUp(t.Context(), w.window())
			require.NoError(t, err)
			assert.Equal(t, 1, report.BucketsFolded)

			w.table.Advance(time.Minute)

			marker = markerOf(t, roller)
			assert.True(t, marker.Found, "the confirm marker is alive")
			assert.True(t, marker.Confirmed)
			assert.Equal(t, row.wantFlags, w.counts(t))
		})
	}
}

// A shard aggregate has no age test: a read right after the fold takes it, and a record that arrived after the fold
// shows only after the next pass, at any age of the item (the number does not go down when it ages).
func TestStore_Counts_LateRecordsAndAnAgingAggregate(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	roller := w.roller(t, w.client)

	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	_, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	w.packed(t, store.Hour, "w2", map[string]int64{rollFlag: 2, rollLate: 4})

	got := make([]map[string]int64, 0, 8)

	for _, age := range []time.Duration{0, 5 * time.Minute, 20 * time.Minute, time.Hour} {
		w.table.Advance(age)
		got = append(got, w.counts(t, rollFlag), w.counts(t))
	}

	one := map[string]int64{rollFlag: 3}
	assert.Equal(
		t,
		[]map[string]int64{one, one, one, one, one, one, one, one},
		got,
		"the aggregate at every age, named and whole set (a late-only flag is missing from the whole set)",
	)

	assert.Equal(
		t, int64(0), w.counts(t, rollLate)[rollLate],
		"documented: the shard item lists every flag of its fold, so a flag counted by late records only reads zero",
	)

	w.advanceTo(dynamoschema.SecondPassAt(rollEnd()).Add(time.Minute))

	_, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	assert.Equal(t, map[string]int64{rollFlag: 5, rollLate: 4}, w.counts(t), "the next pass brings them")
}

// The first aggregate of a shard: a reader that was reading the packed items sees a late record that the fold did not
// count disappear until the next pass. This is the documented case, pinned so that it cannot widen.
func TestStore_Counts_FirstAggregateDropsLateRecordsUntilTheNextPass(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	var (
		between map[string]int64
		once    sync.Once
	)

	roller := w.roller(t, beforeWrites{Client: w.client, act: func() {
		once.Do(func() {
			w.packed(t, store.Hour, "w2", map[string]int64{rollFlag: 2})

			between = w.counts(t, rollFlag)
		})
	}})

	_, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	assert.Equal(t, map[string]int64{rollFlag: 5}, between, "no aggregate yet: the packed items, late record included")
	assert.Equal(
		t,
		map[string]int64{rollFlag: 3},
		w.counts(t, rollFlag),
		"the first aggregate: its fold, without the late record",
	)

	w.advanceTo(dynamoschema.SecondPassAt(rollEnd()).Add(time.Minute))

	_, err = roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	assert.Equal(t, map[string]int64{rollFlag: 5}, w.counts(t, rollFlag), "back at the next pass")
}

// The marker is stamped when it is written, not when the fold started.
func TestRoller_RollUp_MarkerTimeIsTheWrite(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	started := w.table.Now()
	roller := w.roller(t, slowWrites{Client: w.client, table: w.table})

	report, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	assert.Equal(t, 11, report.Writes, "257 items in chunks of 25")
	assert.Equal(t, started.Add(11*7*time.Minute).Unix(), markerOf(t, roller).At.Unix())
}

// A whole-set read takes the shards that have an aggregate item from it and reads only the others from the packed
// items: with the item of one shard missing (it has not reached this region) the numbers are still the true ones.
func TestStore_Counts_WholeSetReadsAMissingShardFromPackedItems(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	roller := w.roller(t, w.client)

	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3, rollFlagB: 1, rollFlagC: 2})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	_, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	want := map[string]int64{rollFlag: 3, rollFlagB: 1, rollFlagC: 2}

	before := w.table.Stats(rollRegn).Queries
	assert.Equal(t, want, w.counts(t))
	assert.Equal(t, 1, w.table.Stats(rollRegn).Queries-before, "all shard items there: one query")

	require.True(
		t,
		w.table.Delete(
			rollRegn,
			dynamoschema.AggHourPK(rollSet, rollHour()),
			dynamoschema.AggShardSK(dynamoschema.Shard(rollFlagB), 0),
		),
	)

	before = w.table.Stats(rollRegn).Queries
	assert.Equal(t, want, w.counts(t), "one shard item missing: the packed items of that shard give the true numbers")
	assert.Equal(
		t,
		3,
		w.table.Stats(rollRegn).Queries-before,
		"the aggregate partition, the shard, the shared partition",
	)

	assert.Equal(t, int64(1), w.counts(t, rollFlagB)[rollFlagB], "the named read of the missing shard: packed items")
}
