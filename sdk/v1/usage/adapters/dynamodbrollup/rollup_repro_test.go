package dynamodbrollup_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

// reproWorld is a two-region table in which single items can be made slow to replicate.
type reproWorld struct {
	table *ddbglobal.Table
	slow  map[string]time.Duration // partition + "|" + sort key -> lag
	east  *dynamodbrollup.Roller
	west  *dynamodbstore.Store
}

func newReproWorld(t *testing.T) *reproWorld {
	t.Helper()

	table := ddbglobal.New(rollEnd(), "east", "west")
	world := &reproWorld{table: table, slow: map[string]time.Duration{}}

	table.SetItemLag(func(partition, sort string) (time.Duration, bool) {
		lag, ok := world.slow[partition+"|"+sort]

		return lag, ok
	})

	east, err := dynamodbrollup.New(
		table.Region("east"),
		dynamodbrollup.WithTable(rollTable),
		dynamodbrollup.WithNow(table.Now),
	)
	require.NoError(t, err)

	west, err := dynamodbstore.New(
		table.Region("west"),
		dynamodbstore.WithTable(rollTable),
		dynamodbstore.WithNow(table.Now),
	)
	require.NoError(t, err)

	world.east, world.west = east, west

	return world
}

func shardItem(flag string) string {
	return dynamoschema.AggHourPK(rollSet, rollHour()) + "|" + dynamoschema.AggShardSK(dynamoschema.Shard(flag), 0)
}

// write puts the packed item of one writer with the total of one flag in a region.
func (w *reproWorld) write(t *testing.T, region, writer, flag string, total int64, expire time.Time) {
	t.Helper()

	_, err := w.table.Region(region).BatchWriteItem(t.Context(), batchOf(map[string]types.AttributeValue{
		dynamoschema.AttrPK: sattr(dynamoschema.HourPK(rollSet, rollHour(), dynamoschema.Shard(flag))),
		dynamoschema.AttrSK: sattr(writer),
		dynamoschema.AttrCounts: &types.AttributeValueMemberM{
			Value: map[string]types.AttributeValue{flag: nattr(total)},
		},
		dynamoschema.AttrVersion: nattr(1), dynamoschema.AttrExp: nattr(expire.Unix()),
	}))
	require.NoError(t, err)
}

func (w *reproWorld) advanceTo(at time.Time) { w.table.Advance(at.Sub(w.table.Now())) }

func (w *reproWorld) fold(t *testing.T) {
	t.Helper()

	_, err := w.east.RollUp(t.Context(), &dynamodbrollup.RollUpOptions{
		From: rollHour(), Until: rollEnd(), FlagSets: []string{rollSet}, Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)
}

func (w *reproWorld) read(t *testing.T, keys ...string) map[string]int64 {
	t.Helper()

	series, err := w.west.Counts(t.Context(), rollSet, store.Hour, rollHour(), rollEnd(), keys)
	require.NoError(t, err)

	out := map[string]int64{}
	for _, one := range series {
		out[one.Key] = one.Buckets[0].Count
	}

	return out
}

func forever() time.Time { return rollEnd().Add(1000 * time.Hour) }

// Review C finding 1. With one aggregate item per flag (the old layout), a later item that reached the other region
// before an earlier one made a whole-set read drop a flag (the marker's count of items matched a different set). The
// answer for a shard is one item now, so an item that is slow to arrive makes its shard read from the packed items
// and never leaves a flag out: the layout cannot hold the state of the finding (a flag spread over two items); the
// row pins the outcome.
func TestStore_Counts_Repro_LaterItemBeforeEarlierOne(t *testing.T) {
	t.Parallel()

	w := newReproWorld(t)

	require.NotEqual(t, dynamoschema.Shard(rollFlag), dynamoschema.Shard(rollLate))

	w.slow[shardItem(rollFlag)] = 20 * time.Hour

	for _, flag := range []string{rollFlag, rollFlagB, rollFlagC} {
		w.write(t, "east", "w1", flag, 3, forever())
	}

	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))
	w.fold(t)
	w.advanceTo(w.table.Now().Add(time.Minute))

	w.write(t, "east", "w2", rollLate, 4, forever())
	w.advanceTo(dynamoschema.SecondPassAt(rollEnd()).Add(time.Minute))
	w.fold(t)
	w.advanceTo(w.table.Now().Add(time.Minute))

	assert.Equal(
		t, map[string]int64{rollFlag: 3, rollFlagB: 3, rollFlagC: 3, rollLate: 4}, w.read(t),
		"the item of flag-a has not arrived: its shard is read from the packed items of the region",
	)
	assert.Equal(t, map[string]int64{rollFlag: 3}, w.read(t, rollFlag))
}

// Review C finding 2. A named read returned zero for a flag with counts behind a confirmed marker whose aggregate had
// not arrived. No read uses the marker now. The same sequence reads zero for the other documented reason (its shard
// item, from the final pass, does not list a flag that only late records counted), until the shard item of the confirm
// pass reaches the region; the row pins both numbers.
func TestStore_Counts_Repro_ConfirmedMarkerBeforeItsItem(t *testing.T) {
	t.Parallel()

	w := newReproWorld(t)
	w.write(t, "east", "w1", rollFlag, 3, forever())

	// late flag, written in the west before the exporter stops taking records (24 hours after the bucket), reaches the
	// east after the final pass
	w.slow[dynamoschema.HourPK(rollSet, rollHour(), dynamoschema.Shard(rollLate))+"|w3"] = 40 * time.Minute
	w.advanceTo(rollEnd().Add(24*time.Hour - 5*time.Minute))
	w.write(t, "west", "w3", rollLate, 5, forever())

	w.advanceTo(dynamoschema.FinalPassAt(rollEnd()).Add(time.Minute))
	w.fold(t)
	w.advanceTo(w.table.Now().Add(time.Minute))

	w.slow[shardItem(rollLate)] = 40 * time.Minute
	w.advanceTo(dynamoschema.ConfirmPassAt(rollEnd()).Add(time.Minute))
	w.fold(t)
	w.advanceTo(w.table.Now().Add(time.Minute))

	assert.Equal(t, int64(0), w.read(t, rollLate)[rollLate],
		"documented: the item of the final pass does not list a flag counted by late records only")

	w.advanceTo(w.table.Now().Add(time.Hour))

	assert.Equal(t, int64(5), w.read(t, rollLate)[rollLate], "the item of the confirm pass has arrived")
	assert.Equal(t, map[string]int64{rollFlag: 3, rollLate: 5}, w.read(t))
}

// Review C finding 3. A fold lowered a sum when the packed item of one writer had expired and the other's had not: 5
// became 2. The fold keeps the greater of the stored and the computed number.
func TestStore_Counts_Repro_PartialExpiryDoesNotLowerASum(t *testing.T) {
	t.Parallel()

	w := newReproWorld(t)
	w.write(t, "east", "w1", rollFlag, 3, rollEnd().Add(24*time.Hour))
	w.write(t, "east", "w2", rollFlag, 2, forever())

	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))
	w.fold(t)
	w.advanceTo(w.table.Now().Add(time.Minute))

	assert.Equal(t, int64(5), w.read(t, rollFlag)[rollFlag], "after the first pass")

	w.advanceTo(dynamoschema.ConfirmPassAt(rollEnd()).Add(time.Minute))
	w.fold(t)
	w.advanceTo(w.table.Now().Add(time.Minute))

	assert.Equal(t, int64(5), w.read(t, rollFlag)[rollFlag], "after the confirm pass, w1 has expired")
	assert.Equal(t, map[string]int64{rollFlag: 5}, w.read(t))
}

// flagsOfOneShard is n flag keys of 900 bytes that all fall in the shard of the first one.
func flagsOfOneShard(n int) []string {
	var out []string

	long := strings.Repeat("x", 900)

	for i := 0; len(out) < n; i++ {
		flag := fmt.Sprintf("%s%d", long, i)
		if len(out) == 0 || dynamoschema.Shard(flag) == dynamoschema.Shard(out[0]) {
			out = append(out, flag)
		}
	}

	return out
}

// A shard whose totals pass the size budget is split into parts of one write. A reader uses it only when it holds every
// part: with one part lagging the shard is read from the packed items, and the numbers are right either way.
func TestStore_Counts_SplitShardWithALaggingPartIsReadPacked(t *testing.T) {
	t.Parallel()

	w := newReproWorld(t)
	flags := flagsOfOneShard(400)
	totals := map[string]types.AttributeValue{}
	want := map[string]int64{}

	for i, flag := range flags {
		totals[flag] = nattr(int64(i + 1))
		want[flag] = int64(i + 1)
	}

	_, err := w.table.Region("east").BatchWriteItem(t.Context(), batchOf(map[string]types.AttributeValue{
		dynamoschema.AttrPK:      sattr(dynamoschema.HourPK(rollSet, rollHour(), dynamoschema.Shard(flags[0]))),
		dynamoschema.AttrSK:      sattr("w1"),
		dynamoschema.AttrCounts:  &types.AttributeValueMemberM{Value: totals},
		dynamoschema.AttrVersion: nattr(1), dynamoschema.AttrExp: nattr(forever().Unix()),
	}))
	require.NoError(t, err)

	partition := dynamoschema.AggHourPK(rollSet, rollHour())
	w.slow[partition+"|"+dynamoschema.AggShardSK(dynamoschema.Shard(flags[0]), 1)] = 20 * time.Hour

	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))
	w.fold(t)
	w.advanceTo(w.table.Now().Add(time.Minute))

	last := flags[len(flags)-1]

	assert.Equal(t, want, w.read(t), "part 1 has not arrived: the shard is read from the packed items")
	assert.Equal(t, map[string]int64{last: want[last]}, w.read(t, last), "named: the same")

	w.advanceTo(w.table.Now().Add(20 * time.Hour))

	before := w.table.Stats("west").Queries
	assert.Equal(t, want, w.read(t), "both parts there")
	assert.Equal(t, 1, w.table.Stats("west").Queries-before, "one query of the aggregate partition")
	assert.Equal(t, map[string]int64{last: want[last]}, w.read(t, last), "named, both parts there")
}

// A fold that finds nothing new writes no shard item; the marker is the only write.
func TestRoller_RollUp_SecondFoldWritesNoShard(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	roller := w.roller(t, w.client)
	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	first, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)
	assert.Equal(t, dynamoschema.Shards, first.ShardsFolded)

	forced := w.window()
	forced.Force = true

	second, err := roller.RollUp(t.Context(), forced)
	require.NoError(t, err)
	assert.Equal(t, 0, second.ShardsFolded)
	assert.Equal(t, dynamoschema.Shards, second.ShardsSkipped)
	assert.Equal(t, 1, second.ItemsWritten, "the marker")
}

// A bucket named twice in one call has its marker in both positions of the answer, also across two requests.
func TestRoller_Markers_RepeatedBucketsKeepEveryPosition(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	roller := w.roller(t, w.client)
	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	_, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	// 101 distinct buckets (two requests of at most 100 keys), the folded one is the 101st; a 102nd position repeats it
	refs := make([]dynamodbrollup.BucketRef, 102)
	for i := range 100 {
		refs[i] = dynamodbrollup.BucketRef{
			FlagSet: rollSet,
			Kind:    store.Hour,
			Start:   rollHour().Add(-time.Duration(i+1) * time.Hour),
		}
	}

	refs[100] = dynamodbrollup.BucketRef{FlagSet: rollSet, Kind: store.Hour, Start: rollHour()}
	refs[101] = refs[100]

	got, err := roller.Markers(t.Context(), refs)
	require.NoError(t, err)

	assert.True(t, got[100].Found, "the 101st distinct key, in the second request")
	assert.True(t, got[101].Found, "its repeat")
	assert.False(t, got[0].Found)
}

// A window that starts inside a bucket leaves that bucket out: From is inclusive of aligned starts only.
func TestRoller_RollUp_FromInsideABucketLeavesItOut(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	opts := w.window()
	opts.From = rollHour().Add(30 * time.Minute)
	opts.Until = rollEnd().Add(time.Hour)

	report, err := w.roller(t, w.client).RollUp(t.Context(), opts)
	require.NoError(t, err)
	assert.Equal(t, dynamodbrollup.RollUpReport{BucketsWaiting: 1}, report, "only the next hour, which is young")
}
