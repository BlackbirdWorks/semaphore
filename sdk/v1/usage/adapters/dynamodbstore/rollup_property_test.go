package dynamodbstore_test

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

const (
	propEast = "east"
	propWest = "west"
	// propMaxLag is the longest time that an item takes to reach the other region: inside the replication margin.
	propMaxLag = 12 * time.Minute
)

func propFlags() []string { return []string{"flag-a", rollFlagB, rollFlagC, "flag-d"} }

type propWriter struct{ name, region string }

func propWriters() []propWriter {
	return []propWriter{{"w1", propEast}, {"w2", propEast}, {"w3", propWest}, {"w4", propWest}}
}

func propRegions() []string { return []string{propEast, propWest} }

// propWorld is a two-region table, four writers, and what the writers have written (the true totals).
type propWorld struct {
	table  *ddbglobal.Table
	rng    *rand.Rand
	totals map[string]map[string]int64 // writer -> flag -> running total
	truth  map[string]int64
	vers   map[string]int64
	rolls  map[string]*dynamodbstore.Roller
	reads  map[string]*dynamodbstore.Store
}

func newPropWorld(t *testing.T, seed uint64) *propWorld {
	t.Helper()

	table := ddbglobal.New(rollHour().Add(time.Minute), propEast, propWest)
	table.SetItemLag(func(partition, sort string) (time.Duration, bool) {
		sum := fnv.New64a()
		_, _ = fmt.Fprintf(sum, "%d|%s|%s", seed, partition, sort)

		return time.Duration(sum.Sum64() % uint64(propMaxLag/time.Second) * uint64(time.Second)), true
	})

	w := &propWorld{
		table: table, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		totals: map[string]map[string]int64{}, truth: map[string]int64{}, vers: map[string]int64{},
		rolls: map[string]*dynamodbstore.Roller{}, reads: map[string]*dynamodbstore.Store{},
	}

	for _, region := range []string{propEast, propWest} {
		roller, err := dynamodbstore.NewRoller(table.Region(region), rollTable, dynamodbstore.WithNow(table.Now))
		require.NoError(t, err)

		reader, err := dynamodbstore.New(table.Region(region), rollTable, dynamodbstore.WithNow(table.Now))
		require.NoError(t, err)

		w.rolls[region], w.reads[region] = roller, reader
	}

	return w
}

// write adds to the running total of a writer for a flag and puts the item of its shard (the whole map of the shard).
func (w *propWorld) write(t *testing.T, writer, region, flag string, add int64) {
	t.Helper()

	if w.totals[writer] == nil {
		w.totals[writer] = map[string]int64{}
	}

	w.totals[writer][flag] += add
	w.truth[flag] += add

	shard := dynamoschema.Shard(flag)
	counts := map[string]types.AttributeValue{}

	for _, other := range propFlags() {
		if dynamoschema.Shard(other) == shard && w.totals[writer][other] > 0 {
			counts[other] = nattr(w.totals[writer][other])
		}
	}

	w.vers[writer+shard]++

	_, err := w.table.Region(region).BatchWriteItem(t.Context(), batchOf(
		map[string]types.AttributeValue{
			dynamoschema.AttrPK: sattr(
				dynamoschema.HourPK(rollSet, rollHour(), shard),
			),
			dynamoschema.AttrSK:      sattr(writer),
			dynamoschema.AttrCounts:  &types.AttributeValueMemberM{Value: counts},
			dynamoschema.AttrVersion: nattr(w.vers[writer+shard]),
			dynamoschema.AttrExp:     nattr(rollEnd().Add(1000 * time.Hour).Unix()),
		}))
	require.NoError(t, err)
}

// packedSum is what the replica of the region holds of the flag in the packed items.
func (w *propWorld) packedSum(region, flag string) int64 {
	var sum int64

	partition := dynamoschema.HourPK(rollSet, rollHour(), dynamoschema.Shard(flag))

	for _, held := range w.table.Items(region) {
		pk, _ := held[dynamoschema.AttrPK].(*types.AttributeValueMemberS)
		counts, ok := held[dynamoschema.AttrCounts].(*types.AttributeValueMemberM)

		if !ok || pk == nil || pk.Value != partition {
			continue
		}

		if total, has := counts.Value[flag].(*types.AttributeValueMemberN); has {
			var n int64

			_, _ = fmt.Sscan(total.Value, &n)
			sum += n
		}
	}

	return sum
}

func (w *propWorld) fold(t *testing.T, region string) {
	t.Helper()

	_, err := w.rolls[region].RollUp(t.Context(), &dynamodbstore.RollUpOptions{
		From: rollHour(), Until: rollEnd(), FlagSets: []string{rollSet}, Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)
}

// aggItem is the totals of the aggregate item of the shard of the flag that the replica of the region holds now.
func (w *propWorld) aggItem(region, flag string) (map[string]int64, bool) {
	partition := dynamoschema.AggHourPK(rollSet, rollHour())
	sortKey := dynamoschema.AggShardSK(dynamoschema.Shard(flag), 0)

	for _, held := range w.table.Items(region) {
		pk, _ := held[dynamoschema.AttrPK].(*types.AttributeValueMemberS)
		sk, _ := held[dynamoschema.AttrSK].(*types.AttributeValueMemberS)
		counts, ok := held[dynamoschema.AttrCounts].(*types.AttributeValueMemberM)

		if !ok || pk == nil || sk == nil || pk.Value != partition || sk.Value != sortKey {
			continue
		}

		out := map[string]int64{}

		for name, total := range counts.Value {
			var value int64

			if held, isNum := total.(*types.AttributeValueMemberN); isNum {
				_, _ = fmt.Sscan(held.Value, &value)
			}

			out[name] = value
		}

		return out, true
	}

	return nil, false
}

func (w *propWorld) count(t *testing.T, region string, keys ...string) map[string]int64 {
	t.Helper()

	series, err := w.reads[region].Counts(t.Context(), rollSet, store.Hour, rollHour(), rollEnd(), keys)
	require.NoError(t, err)

	out := map[string]int64{}
	for _, one := range series {
		out[one.Key] = one.Buckets[0].Count
	}

	return out
}

// lastRead is what the previous named read of a flag in a region saw.
type lastRead struct {
	count int64
	item  bool
	still bool
}

// propRun is one seed of the property test.
type propRun struct {
	*propWorld

	last map[string]lastRead
}

// step moves the clock, and may write, fold and read, checking the reads of the first three properties as it goes.
func (r *propRun) step(t *testing.T, capAt time.Time) {
	t.Helper()

	r.table.Advance(time.Duration(1+r.rng.IntN(40)) * time.Minute)

	if !r.table.Now().After(capAt) && r.rng.IntN(3) > 0 {
		writers, flags := propWriters(), propFlags()
		one := writers[r.rng.IntN(len(writers))]
		r.write(t, one.name, one.region, flags[r.rng.IntN(len(flags))], int64(1+r.rng.IntN(5)))
	}

	if r.rng.IntN(3) == 0 {
		r.fold(t, propRegions()[r.rng.IntN(2)])
	}

	region := propRegions()[r.rng.IntN(2)]
	flags := propFlags()

	r.check(t, region, flags[r.rng.IntN(len(flags))])

	r.wholeSet(t, region)
}

// check reads a named flag in a region and asserts properties 1, 2 and 4, and the whole set for 5.
func (r *propRun) check(t *testing.T, region, flag string) {
	t.Helper()

	totals, item := r.aggItem(region, flag)
	got := r.count(t, region, flag)[flag]
	still := r.table.Pending() == 0
	name := fmt.Sprintf("%s %s at +%s", region, flag, r.table.Now().Sub(rollEnd()).Round(time.Minute))

	assert.LessOrEqual(t, got, r.truth[flag], "(1) never more than written: "+name)

	if r.packedSum(region, flag) > 0 && (!item || totals[flag] > 0) {
		assert.Positive(t, got, "(2) a named read is not zero unless its shard item omits it: "+name)
	}

	if item {
		assert.GreaterOrEqual(t, got, totals[flag], "(5) a named read is not below its shard item: "+name)
	}

	key := region + flag
	if before, seen := r.last[key]; seen && before.still && still && got < before.count {
		assert.True(t, !before.item && item, "(4) the only decrease is across the first shard item: "+name)
	}

	r.last[key] = lastRead{count: got, item: item, still: still}
}

// wholeSet reads the whole set in a region and asserts property 5: for every shard item that the region holds, the read
// has every flag the item lists, at least as high as the item; and for every shard the region holds no item for, the
// read is not below the packed items of the region (nothing to omit or under-report).
func (r *propRun) wholeSet(t *testing.T, region string) {
	t.Helper()

	got := r.count(t, region)
	name := fmt.Sprintf("%s at +%s", region, r.table.Now().Sub(rollEnd()).Round(time.Minute))

	for _, flag := range propFlags() {
		assert.LessOrEqual(t, got[flag], r.truth[flag], "(1) whole set, never more than written: "+name+" "+flag)

		totals, item := r.aggItem(region, flag)
		if item {
			if listed, has := totals[flag]; has {
				assert.GreaterOrEqual(
					t,
					got[flag],
					listed,
					"(5) whole set, a flag of a shard item is not omitted or lowered: "+name+" "+flag,
				)
			}

			continue
		}

		assert.GreaterOrEqual(
			t,
			got[flag],
			r.packedSum(region, flag),
			"(5) whole set, a shard with no item is read from the packed items: "+name+" "+flag,
		)
	}
}

// confirm runs the confirm pass on a converged table, east and then west, and asserts property 3.
func (r *propRun) confirm(t *testing.T) {
	t.Helper()

	r.table.Settle()
	r.table.Advance(dynamoschema.ConfirmDelay)
	r.table.Advance(dynamoschema.MaxDirtyAge)
	r.table.Settle()
	r.fold(t, propEast)
	r.table.Settle()
	r.fold(t, propWest)
	r.table.Settle()
	r.table.Advance(time.Minute)

	want := map[string]int64{}

	for flag, total := range r.truth {
		if total > 0 {
			want[flag] = total
		}
	}

	for _, region := range propRegions() {
		assert.Equal(t, want, r.count(t, region), "(3) whole set after the confirm pass, "+region)

		for _, flag := range propFlags() {
			assert.Equal(t, r.truth[flag], r.count(t, region, flag)[flag], "(3) named, "+region+" "+flag)
		}
	}
}

// The reader against a two-region table, with a per-item replication lag, four writers, late records up to the age
// cap, and folds in both regions at random instants. For each seed the reads obey:
//  1. a read is never more than what was written;
//  2. a named read is never zero for a flag that the packed items of its own region hold;
//  3. after the confirm pass on a converged table every read equals what was written;
//  4. between two reads of a named flag in a region, with nothing in flight, the number does not go down, except
//     across the first aggregate item of its shard in that region (the case the documentation states);
//  5. a whole-set read never omits or under-reports a flag that the shard item of its region lists (the item is one
//     answer as of its fold), and reads a shard with no item at least as high as the packed items of the region.
func TestStore_Counts_Property(t *testing.T) {
	t.Parallel()

	seeds := 100
	if raceBuild {
		seeds = 40
	}

	for seed := range seeds {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()

			run := &propRun{propWorld: newPropWorld(t, uint64(seed)+1), last: map[string]lastRead{}}
			capAt := rollEnd().Add(dynamoschema.MaxDirtyAge - time.Hour)

			for run.table.Now().Before(dynamoschema.FinalPassAt(rollEnd()).Add(2 * time.Hour)) {
				run.step(t, capAt)
			}

			run.confirm(t)
		})
	}
}

func batchOf(items ...map[string]types.AttributeValue) *dynamodb.BatchWriteItemInput {
	requests := make([]types.WriteRequest, len(items))
	for i, held := range items {
		requests[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: held}}
	}

	return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{rollTable: requests}}
}
