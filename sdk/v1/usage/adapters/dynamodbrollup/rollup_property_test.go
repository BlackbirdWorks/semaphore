package dynamodbrollup_test

import (
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

const (
	propEast = "east"
	propWest = "west"
	// propMaxLag is the longest time that one write takes to reach the other region: inside the replication margin,
	// the bound that the documentation states. A seed draws the lag of every single write (not of every key) below it.
	propMaxLag = dynamoschema.ReplicationMargin - time.Minute
	// propBigFlags is the number of flags of a seed whose shard splits: names of 900 bytes in one shard, so that the
	// part count of the aggregate grows from one to three while the writes continue.
	propBigFlags = 780
	// propBigStep is the number of flags that one write of such a seed touches.
	propBigStep = 20
	// propExpireFloor is the shortest life of a packed item that expires, counted from the final pass: after the final
	// fold of the slowest seed (a step of at most propMaxStep, twice, when the regions fold one after the other) and
	// before the confirm pass.
	propExpireFloor = 45 * time.Minute
	// propExpireSpan is the longest time that a packed item that expires lives past the floor.
	propExpireSpan = 30 * time.Hour
	// propMaxStep is the longest step of the clock.
	propMaxStep = 20
)

type propWriter struct{ name, region string }

// propLag draws the replication time of every write on its own, from the seed, the item and the number of writes of
// that item, so that two writes of one item can reach the other region out of order.
type propLag struct {
	count map[string]int
	seed  uint64
	bound time.Duration
	mu    sync.Mutex
}

// propWorld is a two-region table, four writers, and what the writers have written (the true totals).
type propWorld struct {
	table  *ddbglobal.Table
	rng    *rand.Rand
	totals map[string]map[string]int64 // writer -> flag -> running total
	truth  map[string]int64
	vers   map[string]int64
	rolls  map[string]*dynamodbrollup.Roller
	reads  map[string]*dynamodbstore.Store
	cursor map[string]int
	flags  []string
	big    bool
}

// aggItem is one part item of an aggregate that a replica holds.
type aggItem struct {
	counts map[string]types.AttributeValue
	gen    string
	parts  int
}

// lastRead is what the previous read of a flag in a region saw.
type lastRead struct {
	count int64
	item  bool
}

// propRun is one seed of the property test.
type propRun struct {
	*propWorld

	last map[string]lastRead
	owed map[string]bool
	held map[string]map[string]int64
}

func propWriters() []propWriter {
	return []propWriter{{"w1", propEast}, {"w2", propEast}, {"w3", propWest}, {"w4", propWest}}
}

func propRegions() []string { return []string{propEast, propWest} }

func propSmallFlags() []string { return []string{"flag-a", rollFlagB, rollFlagC, "flag-d"} }

func newPropLag(seed uint64, bound time.Duration) *propLag {
	return &propLag{seed: seed, bound: bound, count: map[string]int{}}
}

func (l *propLag) of(partition, sort string) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	key := partition + "|" + sort
	l.count[key]++

	sum := fnv.New64a()
	//nolint:errcheck // best-effort write in test handler or fake
	_, _ = fmt.Fprintf(sum, "%d|%s|%d", l.seed, key, l.count[key])

	return time.Duration(sum.Sum64()%uint64(l.bound/time.Second)) * time.Second, true
}

func newPropWorld(
	t *testing.T, seed uint64, flags []string, lag func(partition, sort string) (time.Duration, bool),
) *propWorld {
	t.Helper()

	table := ddbglobal.New(rollHour().Add(time.Minute), propEast, propWest)
	table.SetItemLag(lag)

	w := &propWorld{
		table: table, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		totals: map[string]map[string]int64{}, truth: map[string]int64{}, vers: map[string]int64{},
		rolls: map[string]*dynamodbrollup.Roller{}, reads: map[string]*dynamodbstore.Store{},
		flags: flags, cursor: map[string]int{}, big: len(flags) > len(propSmallFlags()),
	}

	for _, region := range propRegions() {
		roller, err := dynamodbrollup.New(
			table.Region(region),
			dynamodbrollup.WithTable(rollTable),
			dynamodbrollup.WithNow(table.Now),
		)
		require.NoError(t, err)

		reader, err := dynamodbstore.New(
			table.Region(region),
			dynamodbstore.WithTable(rollTable),
			dynamodbstore.WithNow(table.Now),
		)
		require.NoError(t, err)

		w.rolls[region], w.reads[region] = roller, reader
	}

	return w
}

// bigFlags is n flag keys of 900 bytes that all fall in one shard.
func bigFlags(n int) []string {
	return flagsOfOneShard(n)
}

// expiry is the expiry of a packed item written now: forever, or a time past the final pass (and often before the
// confirm pass, so that the confirm pass computes less than is stored). A packed item that expires before a later write
// of another writer is a limit that the documentation states (see TestStore_Counts_ExpiredWriterShareIsLost).
func (w *propWorld) expiry() int64 {
	if w.rng.IntN(2) == 0 {
		return forever().Unix()
	}

	span := time.Duration(w.rng.Int64N(int64(propExpireSpan)))

	return dynamoschema.FinalPassAt(rollEnd()).Add(propExpireFloor + span).Unix()
}

// pick is the flags that one write touches.
func (w *propWorld) pick(writer int) []string {
	if !w.big {
		return []string{w.flags[w.rng.IntN(len(w.flags))]}
	}

	span := len(w.flags) / len(propWriters())
	own := w.flags[writer*span : (writer+1)*span]
	key := strconv.Itoa(writer)
	out := make([]string, 0, propBigStep)

	for range propBigStep {
		out = append(out, own[w.cursor[key]%len(own)])
		w.cursor[key]++
	}

	return out
}

// write adds to the running totals of a writer for the flags and puts the items of the shards that they touch (each
// the whole map of the writer for that shard).
func (w *propWorld) write(t *testing.T, writer int, picks []string, add int64) {
	t.Helper()

	one := propWriters()[writer]
	if w.totals[one.name] == nil {
		w.totals[one.name] = map[string]int64{}
	}

	shards := map[string]bool{}

	for _, flag := range picks {
		w.totals[one.name][flag] += add
		w.truth[flag] += add
		shards[dynamoschema.Shard(flag)] = true
	}

	items := make([]map[string]types.AttributeValue, 0, len(shards))

	for shard := range shards {
		counts := map[string]types.AttributeValue{}

		for flag, total := range w.totals[one.name] {
			if dynamoschema.Shard(flag) == shard {
				counts[flag] = nattr(total)
			}
		}

		w.vers[one.name+shard]++

		items = append(items, map[string]types.AttributeValue{
			dynamoschema.AttrPK:      sattr(dynamoschema.HourPK(rollSet, rollHour(), shard)),
			dynamoschema.AttrSK:      sattr(one.name),
			dynamoschema.AttrCounts:  &types.AttributeValueMemberM{Value: counts},
			dynamoschema.AttrVersion: nattr(w.vers[one.name+shard]),
			dynamoschema.AttrExp:     nattr(w.expiry()),
		})
	}

	_, err := w.table.Region(one.region).BatchWriteItem(t.Context(), batchOf(items...))
	require.NoError(t, err)
}

func (w *propWorld) fold(t *testing.T, region string) {
	t.Helper()

	before := w.stored(region)

	_, err := w.rolls[region].RollUp(t.Context(), &store.RollUpOptions{
		From: rollHour(), Until: rollEnd(), FlagSets: []string{rollSet}, Kinds: []store.Granularity{store.Hour},
	})
	require.NoError(t, err)

	// A fold keeps the greatest total of each flag over every part item that its region holds, whatever their gen:
	// the part items of one write replicate one by one, and a flag moves between parts when the cut points change.
	for flag, was := range before {
		assert.GreaterOrEqual(
			t,
			w.stored(region)[flag],
			was,
			"(4) a fold in "+region+" lowered the stored "+shorten(flag),
		)
	}
}

// aggParts are the part items of the aggregate of the bucket in a region, by shard and part number.
func (w *propWorld) aggParts(region string) map[string]map[int]aggItem {
	partition := dynamoschema.AggHourPK(rollSet, rollHour())
	out := map[string]map[int]aggItem{}

	for _, held := range w.table.Items(region) {
		//nolint:errcheck // optional type assertion in test fake or helper
		pk, _ := held[dynamoschema.AttrPK].(*types.AttributeValueMemberS)
		//nolint:errcheck // optional type assertion in test fake or helper
		sortKey, _ := held[dynamoschema.AttrSK].(*types.AttributeValueMemberS)

		if pk == nil || sortKey == nil || pk.Value != partition {
			continue
		}

		shard, part, ok := dynamoschema.ParseAggShardSK(sortKey.Value)
		if !ok {
			continue
		}

		one := aggItem{}

		if gen, isText := held[dynamoschema.AttrGen].(*types.AttributeValueMemberS); isText {
			one.gen = gen.Value
		}

		if n, isNum := held[dynamoschema.AttrParts].(*types.AttributeValueMemberN); isNum {
			//nolint:errcheck // test fake parses controlled numeric fixture
			one.parts, _ = strconv.Atoi(n.Value)
		}

		if counts, isMap := held[dynamoschema.AttrCounts].(*types.AttributeValueMemberM); isMap {
			one.counts = counts.Value
		}

		if out[shard] == nil {
			out[shard] = map[int]aggItem{}
		}

		out[shard][part] = one
	}

	return out
}

// itemShards is the shards for which the replica of the region holds a complete aggregate: part 0 and every part that
// it counts, all of one write (one gen). A reader answers from nothing less; while the parts of a split shard are in
// flight it reads the packed items, which are fresher than any aggregate.
func (w *propWorld) itemShards(region string) map[string]bool {
	out := map[string]bool{}

	for shard, parts := range w.aggParts(region) {
		base, ok := parts[0]
		if !ok || base.parts < 1 {
			continue
		}

		whole := true

		for n := 1; n < base.parts; n++ {
			other, held := parts[n]
			whole = whole && held && other.gen == base.gen && other.parts == base.parts
		}

		out[shard] = whole
	}

	return out
}

// stored is the greatest total of each flag over every part item that the region holds, whatever its gen: what a fold
// takes from the aggregate (the fold keeps the greater of that and what the packed items sum to).
func (w *propWorld) stored(region string) map[string]int64 {
	out := map[string]int64{}

	for _, parts := range w.aggParts(region) {
		for _, one := range parts {
			for flag, value := range one.counts {
				number, isNum := value.(*types.AttributeValueMemberN)
				if !isNum {
					continue
				}

				//nolint:errcheck // test fake parses controlled numeric fixture
				n, _ := strconv.ParseInt(number.Value, 10, 64)
				out[flag] = max(out[flag], n)
			}
		}
	}

	return out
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

// step moves the clock to a random instant (or to a special one: the passes, the start of the quiet time before the
// first two, the age cap). When a pass falls due, both regions fold at that very instant (in a random order), or the
// first folds then and the other at the next step (interleaved). Then it may write (never in the quiet time) and reads
// at that instant, whatever is in flight.
func (r *propRun) step(t *testing.T, capAt time.Time) {
	t.Helper()

	end := rollEnd()
	before := dynamoschema.PassDue(end, r.table.Now())
	next := r.table.Now().Add(time.Duration(1+r.rng.IntN(propMaxStep)) * time.Minute)

	special := append(quietFroms(), capAt, dynamoschema.FirstPassAt(end), dynamoschema.SecondPassAt(end),
		dynamoschema.FinalPassAt(end), dynamoschema.ConfirmPassAt(end))
	forced := false

	for _, instant := range special {
		if instant.After(r.table.Now()) && !instant.After(next) {
			next, forced = instant, instant.Equal(capAt)
		}
	}

	r.table.Advance(next.Sub(r.table.Now()))
	r.folds(t, dynamoschema.PassDue(end, r.table.Now()) != before)

	if !r.table.Now().After(capAt) && !r.quiet() && (forced || r.rng.IntN(3) > 0) {
		writer := r.rng.IntN(len(propWriters()))
		r.write(t, writer, r.pick(writer), int64(1+r.rng.IntN(5)))
	}

	for _, region := range propRegions() {
		r.check(t, region)
	}
}

// quiet is true in the replication margin before the first and the second pass, up to the pass itself.
func (r *propRun) quiet() bool {
	now := r.table.Now()

	for _, from := range quietFroms() {
		if !now.Before(from) && now.Before(from.Add(dynamoschema.ReplicationMargin)) {
			return true
		}
	}

	return false
}

// quietFroms are the instants from which no write is made until the first and the second pass: the replication
// margin before it. A write later than that can be missing from a fold in the other region, and a fold of both regions
// at about the same time then lowers the aggregate (see TestStore_Counts_LagBeyondTheMarginLowersTheAggregate).
func quietFroms() []time.Time {
	end := rollEnd()

	return []time.Time{
		dynamoschema.FirstPassAt(end).Add(-dynamoschema.ReplicationMargin),
		dynamoschema.SecondPassAt(end).Add(-dynamoschema.ReplicationMargin),
	}
}

// folds runs the folds that are due: on a new pass both regions are owed one. Together, both fold at that instant; or
// the first (in a random order) folds at that instant and the other at the next step (interleaved: a later instant, no
// later than the longest step).
func (r *propRun) folds(t *testing.T, crossed bool) {
	t.Helper()

	carried := maps.Clone(r.owed)
	regions := propRegions()

	if crossed {
		if r.rng.IntN(2) == 0 {
			slices.Reverse(regions)
		}

		together := r.rng.IntN(2) == 0

		for i, region := range regions {
			r.owed[region] = true

			if together || i == 0 {
				carried[region] = true
			}
		}
	}

	// in the sampled order: with equal times the later write of the model wins, so either region can win
	for _, region := range regions {
		if carried[region] {
			r.fold(t, region)

			r.owed[region] = false
		}
	}
}

// check reads a named flag and the whole set in a region and asserts, whatever is in flight:
//  1. a read is never more than what was written;
//  2. a read does not go down between two reads in a region, except while the region holds no complete aggregate of
//     the shard of the flag: before the first item, and while the part items of a split shard are in flight, the read
//     comes from the packed items, which are fresher than any aggregate (see
//     TestStore_Counts_SplitShardInFlightReadsLive);
//  4. a fold keeps the greatest total of each flag over every part item that its region holds, whatever their gen.
func (r *propRun) check(t *testing.T, region string) {
	t.Helper()

	have := r.itemShards(region)
	stamp := r.table.Now().Sub(rollEnd()).Round(time.Minute)
	named := r.flags[r.rng.IntN(len(r.flags))]
	one := r.count(t, region, named)
	all := r.count(t, region)

	r.compare(
		t,
		fmt.Sprintf("named %s %s at +%s", region, shorten(named), stamp),
		"n"+region+named,
		one[named],
		r.truth[named],
		have[dynamoschema.Shard(named)],
	)

	for _, flag := range r.flags {
		r.compare(
			t,
			fmt.Sprintf("whole %s %s at +%s", region, shorten(flag), stamp),
			"w"+region+flag,
			all[flag],
			r.truth[flag],
			have[dynamoschema.Shard(flag)],
		)
	}
}

func (r *propRun) compare(t *testing.T, name, key string, got, truth int64, item bool) {
	t.Helper()

	assert.LessOrEqual(t, got, truth, "(1) never more than written: "+name)

	if before, seen := r.last[key]; seen && before.item && got < before.count {
		assert.GreaterOrEqual(t, got, before.count, "(2) a read does not go down: "+name)
	}

	r.last[key] = lastRead{count: got, item: item}
}

func shorten(flag string) string {
	if len(flag) > 12 {
		return flag[len(flag)-8:]
	}

	return flag
}

// finish asserts the third property: after the confirm pass has replicated everywhere every read equals the truth.
func (r *propRun) finish(t *testing.T) {
	t.Helper()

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

		for _, flag := range r.flags {
			assert.Equal(t, r.truth[flag], r.count(t, region, flag)[flag], "(3) named, "+region+" "+shorten(flag))
		}
	}
}

// The reader against a two-region table: the replication time of every write drawn on its own below the documented
// bound (the replication margin), four writers, packed items that expire before the final and confirm passes,
// writes up to the age cap, folds in both regions at the same instant and at others, reads at any instant whatever is
// in flight, and in some seeds a shard that splits into one to three parts while the writes continue. For each seed:
//  1. a read is never more than what was written;
//  2. between two reads of a flag in a region the number does not go down, except while the region holds no complete
//     aggregate of the shard of the flag;
//  3. after the confirm pass has replicated everywhere every read equals what was written.
func TestStore_Counts_Property(t *testing.T) {
	t.Parallel()

	seeds, bigSeeds := 30, 20
	if raceBuild {
		seeds, bigSeeds = 12, 4
	}

	big := bigFlags(propBigFlags)

	for seed := range seeds + bigSeeds {
		flags, bound := propSmallFlags(), propMaxLag
		if seed >= seeds {
			flags, bound = big, propMaxLag
		}

		t.Run(fmt.Sprintf("seed %d with %d flags", seed, len(flags)), func(t *testing.T) {
			t.Parallel()

			world := newPropWorld(t, uint64(seed)+1, flags, newPropLag(uint64(seed)+1, bound).of)
			run := &propRun{
				propWorld: world,
				last:      map[string]lastRead{},
				owed:      map[string]bool{},
				held:      map[string]map[string]int64{},
			}
			capAt := rollEnd().Add(dynamoschema.MaxDirtyAge - time.Minute)

			for run.table.Now().Before(dynamoschema.ConfirmPassAt(rollEnd()).Add(time.Hour)) {
				run.step(t, capAt)
			}

			run.finish(t)
		})
	}
}

// The limits that the documentation states, pinned: a fold in a region that has not yet got what another region wrote
// (a write inside the replication lag before the fold, or a lag beyond the margin) can write a lower total than the
// other region wrote, when both fold at the same instant; the later write wins. Two regions fold at the same instant;
// the packed item of the second writer takes the lag to reach the other region.
func TestStore_Counts_LagBeyondTheMarginLowersTheAggregate(t *testing.T) {
	t.Parallel()

	end := rollEnd()
	margin := dynamoschema.ReplicationMargin

	tests := []struct {
		writeAt    time.Time
		foldAt     time.Time
		name       string
		lag        time.Duration
		wantFolded int64
		wantLater  int64
	}{
		{
			name: "lag inside the margin", lag: margin - time.Minute,
			writeAt: end.Add(64 * time.Minute), foldAt: dynamoschema.FirstPassAt(end), wantFolded: 10, wantLater: 10,
		},
		{
			name: "lag beyond the margin", lag: margin + 10*time.Minute,
			writeAt: end.Add(64 * time.Minute), foldAt: dynamoschema.FirstPassAt(end), wantFolded: 10, wantLater: 5,
		},
		{
			name: "write a margin before the second pass", lag: margin - time.Minute,
			writeAt: dynamoschema.SecondPassAt(end).Add(-margin - time.Minute), foldAt: dynamoschema.SecondPassAt(end),
			wantFolded: 10, wantLater: 10,
		},
		{
			name: "write a minute before the second pass", lag: margin - time.Minute,
			writeAt: dynamoschema.SecondPassAt(end).Add(-time.Minute), foldAt: dynamoschema.SecondPassAt(end),
			wantFolded: 10, wantLater: 5,
		},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			packed := dynamoschema.HourPK(rollSet, rollHour(), dynamoschema.Shard(rollFlagB))
			world := newPropWorld(t, 1, []string{rollFlagB}, func(partition, _ string) (time.Duration, bool) {
				if partition == packed {
					return row.lag, true
				}

				return 0, true
			})

			world.write(t, 0, []string{rollFlagB}, 5)
			world.table.Advance(row.writeAt.Sub(world.table.Now()))
			world.write(t, 1, []string{rollFlagB}, 5)
			world.table.Advance(row.foldAt.Sub(world.table.Now()))
			world.fold(t, propEast)
			world.fold(t, propWest)

			assert.Equal(
				t,
				row.wantFolded,
				world.count(t, propEast, rollFlagB)[rollFlagB],
				"east, right after the folds",
			)

			world.table.Advance(time.Minute)

			assert.Equal(
				t,
				row.wantLater,
				world.count(t, propEast, rollFlagB)[rollFlagB],
				"east, once the other fold arrived",
			)
		})
	}
}

// A packed item that expires while another writer goes on counting: the aggregate holds a total per flag (the greater
// of what it stores and what the packed items still hold), so the share of the expired item is lost. The documentation
// asks for a packed retention above the horizon of the roll-up so that it cannot happen.
func TestStore_Counts_ExpiredWriterShareIsLost(t *testing.T) {
	t.Parallel()

	world := newPropWorld(t, 1, []string{rollFlagB}, func(string, string) (time.Duration, bool) { return 0, true })
	end := rollEnd()

	world.write(t, 0, []string{rollFlagB}, 5)
	world.write(t, 1, []string{rollFlagB}, 10)

	_, err := world.table.Region(propEast).BatchWriteItem(t.Context(), batchOf(map[string]types.AttributeValue{
		dynamoschema.AttrPK: sattr(dynamoschema.HourPK(rollSet, rollHour(), dynamoschema.Shard(rollFlagB))),
		dynamoschema.AttrSK: sattr("w1"),
		dynamoschema.AttrCounts: &types.AttributeValueMemberM{
			Value: map[string]types.AttributeValue{rollFlagB: nattr(5)},
		},
		dynamoschema.AttrVersion: nattr(9),
		dynamoschema.AttrExp:     nattr(dynamoschema.SecondPassAt(end).Add(time.Hour).Unix()),
	}))
	require.NoError(t, err)

	world.table.Advance(dynamoschema.SecondPassAt(end).Sub(world.table.Now()))
	world.fold(t, propEast)
	world.table.Advance(time.Minute)

	assert.Equal(t, int64(15), world.count(t, propWest, rollFlagB)[rollFlagB], "after the second pass")

	world.write(t, 1, []string{rollFlagB}, 20)
	world.table.Advance(dynamoschema.FinalPassAt(end).Sub(world.table.Now()))
	world.fold(t, propEast)
	world.table.Advance(time.Minute)

	assert.Equal(
		t,
		int64(30),
		world.count(t, propWest, rollFlagB)[rollFlagB],
		"w1 expired, w2 counted 20 more: 35 written",
	)
}

// The parts of a split shard that carry two different gens (two folds wrote them) are not an answer, even when they
// agree on the number of parts: the reader takes the packed items.
func TestStore_Counts_PartsOfTwoWritesAreReadPacked(t *testing.T) {
	t.Parallel()

	flags := flagsOfOneShard(2)
	world := newPropWorld(t, 1, flags, func(string, string) (time.Duration, bool) { return 0, true })
	shard := dynamoschema.Shard(flags[0])
	partition := dynamoschema.AggHourPK(rollSet, rollHour())

	world.write(t, 0, flags, 1)
	world.table.Advance(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute).Sub(world.table.Now()))

	part := func(sortKey, gen, flag string) map[string]types.AttributeValue {
		return map[string]types.AttributeValue{
			dynamoschema.AttrPK: sattr(partition),
			dynamoschema.AttrSK: sattr(sortKey),
			dynamoschema.AttrCounts: &types.AttributeValueMemberM{
				Value: map[string]types.AttributeValue{flag: nattr(99)},
			},
			dynamoschema.AttrPass: nattr(1),
			dynamoschema.AttrAt:   nattr(world.table.Now().Unix()),
			dynamoschema.AttrGen: sattr(
				gen,
			),
			dynamoschema.AttrParts: nattr(2),
			dynamoschema.AttrExp:   nattr(forever().Unix()),
		}
	}

	marker := map[string]types.AttributeValue{
		dynamoschema.AttrPK:    sattr(partition),
		dynamoschema.AttrSK:    sattr(dynamoschema.MarkerSK),
		dynamoschema.AttrAt:    nattr(world.table.Now().Unix()),
		dynamoschema.AttrPass:  nattr(1),
		dynamoschema.AttrFinal: &types.AttributeValueMemberBOOL{Value: false},
		dynamoschema.AttrConfirmed: &types.AttributeValueMemberBOOL{
			Value: false,
		},
		dynamoschema.AttrExp: nattr(forever().Unix()),
	}

	_, err := world.table.Region(propEast).BatchWriteItem(t.Context(), batchOf(
		part(dynamoschema.AggShardSK(shard, 0), "one", flags[0]),
		part(dynamoschema.AggShardSK(shard, 1), "two", flags[1]),
		marker,
	))
	require.NoError(t, err)

	want := map[string]int64{flags[0]: 1, flags[1]: 1}

	assert.Equal(t, want, world.count(t, propEast), "whole set")
	assert.Equal(t, map[string]int64{flags[0]: 1}, world.count(t, propEast, flags[0]), "named")
}

// The part items of a split shard replicate one by one. While a region holds only some of the parts of a new write (or
// parts of two writes) it reads the shard from the packed items, which hold what was written after the fold; once the
// parts have arrived it reads the aggregate, the snapshot of the pass, which lacks that write until the next pass. So
// a read can go down from the live number to the snapshot, once, for a flag written between two passes. Nothing is
// lost: the final pass folds the write. Seeds 39, 42 and 44 of the property showed it before its check knew that the
// reads of an incomplete split shard are live.
func TestStore_Counts_SplitShardInFlightReadsLive(t *testing.T) {
	t.Parallel()

	end := rollEnd()
	delay := false
	flags := bigFlags(propBigFlags)
	late := flags[0]
	shard := dynamoschema.Shard(late)
	aggregate := dynamoschema.AggHourPK(rollSet, rollHour())

	world := newPropWorld(t, 1, flags, func(partition, sortKey string) (time.Duration, bool) {
		_, part, ok := dynamoschema.ParseAggShardSK(sortKey)
		if delay && ok && partition == aggregate && part > 0 {
			return 20 * time.Minute, true
		}

		return 0, true
	})

	step := len(flags) / len(propWriters())
	for writer := range propWriters() {
		world.write(t, writer, flags[writer*step:(writer+1)*step], 5)
	}

	world.table.Advance(dynamoschema.FirstPassAt(end).Add(time.Minute).Sub(world.table.Now()))
	world.fold(t, propEast)
	world.table.Advance(time.Minute)
	require.Greater(t, len(world.aggParts(propWest)[shard]), 1, "the shard is split into parts")
	assert.Equal(t, int64(5), world.count(t, propWest, late)[late], "west, snapshot of the first pass")

	// Another flag counts before the second pass, so that the second pass writes a new set of parts.
	world.write(t, 1, []string{flags[1]}, 1)

	delay = true

	world.table.Advance(dynamoschema.SecondPassAt(end).Sub(world.table.Now()))
	world.fold(t, propEast)
	world.write(t, 0, []string{late}, 2)
	world.table.Advance(time.Minute)

	assert.False(t, world.itemShards(propWest)[shard], "west holds the first part of the new write and old parts")
	assert.Equal(t, int64(7), world.count(t, propWest, late)[late], "west, parts in flight: packed items, live")
	assert.Equal(t, int64(7), world.count(t, propWest)[late], "west, whole set, parts in flight")

	world.table.Advance(20 * time.Minute)

	assert.True(t, world.itemShards(propWest)[shard], "west holds every part of the second pass")
	assert.Equal(t, int64(5), world.count(t, propWest, late)[late], "west, snapshot of the second pass")
	assert.Equal(t, int64(5), world.count(t, propWest)[late], "west, whole set, snapshot of the second pass")

	delay = false

	world.table.Advance(dynamoschema.FinalPassAt(end).Sub(world.table.Now()))
	world.fold(t, propEast)
	world.table.Advance(time.Minute)

	assert.Equal(t, int64(7), world.count(t, propWest, late)[late], "west, after the final pass")
}

func batchOf(items ...map[string]types.AttributeValue) *dynamodb.BatchWriteItemInput {
	requests := make([]types.WriteRequest, len(items))
	for i, held := range items {
		requests[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: held}}
	}

	return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{rollTable: requests}}
}
