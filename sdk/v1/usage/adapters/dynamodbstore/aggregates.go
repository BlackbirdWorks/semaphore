package dynamodbstore

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// folded reports whether the bucket that starts at start is old enough for the roll-up to have folded it: the first
// pass is due at [dynamoschema.FirstPassAt]. A younger bucket is read from the packed items, and never from the
// aggregates (a fold of a bucket that a writer may still change would be an undercount).
func folded(res store.Granularity, start time.Time, now int64) bool {
	return !time.Unix(now, 0).Before(dynamoschema.FirstPassAt(start.Add(res.Step())))
}

func aggregateOf(res store.Granularity, flagSet string, start time.Time) string {
	if res == store.Day {
		return dynamoschema.AggDayPK(flagSet, start)
	}

	return dynamoschema.AggHourPK(flagSet, start)
}

// aggPart is one item of the aggregate of a shard: the totals it holds, the pass and the time of the write that
// made it, and the number of parts that write had.
type aggPart struct {
	counts map[string]int64
	gen    string
	pass   int64
	at     int64
	parts  int64
	exp    int64
}

// shardParts are the items of the aggregate of one shard of one bucket that a read found, by part number.
type shardParts map[int]aggPart

// complete is the totals of the shard when what was found is one whole answer: the first part is there and so is every
// part that it counts, all of one write (the same pass and time, the same number of parts). Anything less is not an
// answer (replication delivers items one by one, in any order), and the shard is read from the packed items.
func (p shardParts) complete() (map[string]int64, bool) {
	base, ok := p[0]
	if !ok || base.parts < 1 || base.parts > int64(len(p)) {
		return nil, false
	}

	out := make(map[string]int64, len(base.counts))
	maps.Copy(out, base.counts)

	for part := 1; part < int(base.parts); part++ {
		other, held := p[part]
		if !held || other.gen != base.gen || other.parts != base.parts {
			return nil, false
		}

		maps.Copy(out, other.counts)
	}

	return out, true
}

// expiresBefore is true when a part of the shard expires before the instant: a fold that plans a later expiry rewrites
// the shard, so that the aggregate does not expire while the fold says the bucket is kept.
func (p shardParts) expiresBefore(expire int64) bool {
	for _, part := range p {
		if part.exp < expire {
			return true
		}
	}

	return false
}

// aggregates collects what the parallel reads find of the aggregates: the parts of each shard of each bucket, for each
// position of the answer.
type aggregates struct {
	byPos       map[int]map[string]shardParts
	partitions  map[int]string
	positionsOf map[string]int
	mu          sync.Mutex
}

func newAggregates() *aggregates {
	return &aggregates{
		byPos: map[int]map[string]shardParts{}, partitions: map[int]string{}, positionsOf: map[string]int{},
	}
}

func (a *aggregates) track(pos int, partition string) {
	a.partitions[pos] = partition
	a.positionsOf[partition] = pos
}

// take records one item of the aggregate partition of the bucket at pos; an item that is no shard aggregate (the
// marker, the claim) or is not live is left out.
func (a *aggregates) take(pos int, partition string, held item, now int64) {
	sortKey, ok := text(held, dynamoschema.AttrSK)
	shard, part, okShard := dynamoschema.ParseAggShardSK(sortKey)
	counts := readPacked(held, partition, now)

	if !ok || !okShard || counts == nil {
		return
	}

	pass, _ := number(held, dynamoschema.AttrPass)
	wrote, _ := number(held, dynamoschema.AttrAt)
	parts, _ := number(held, dynamoschema.AttrParts)
	exp, _ := number(held, dynamoschema.AttrExp)
	gen, _ := text(held, dynamoschema.AttrGen)

	a.mu.Lock()
	defer a.mu.Unlock()

	shards := a.byPos[pos]
	if shards == nil {
		shards = map[string]shardParts{}
		a.byPos[pos] = shards
	}

	if shards[shard] == nil {
		shards[shard] = shardParts{}
	}

	shards[shard][part] = aggPart{counts: counts, pass: pass, at: wrote, parts: parts, exp: exp, gen: gen}
}

// collect is the function that sorts each item that a read returns into the bucket it belongs to.
func (a *aggregates) collect(now int64) func(item) {
	return func(held item) {
		partition, _ := text(held, dynamoschema.AttrPK)
		if pos, ok := a.positionsOf[partition]; ok {
			a.take(pos, partition, held, now)
		}
	}
}

// readAgain is what has to be read from the packed items after the aggregates were taken: for a whole set the shards
// of each bucket that have no complete aggregate, for named flags the flags of such shards.
type readAgain struct {
	flags  map[int][]string
	shards map[int][]string
}

// commit adds the shards that have a complete aggregate to the answer (a flag that the item does not list is zero:
// the item lists every flag of its shard as of its fold) and returns what is left to read from the packed items.
func (a *aggregates) commit(found *tally, positions []int, keys []string) readAgain {
	again := readAgain{flags: map[int][]string{}, shards: map[int][]string{}}

	for _, pos := range positions {
		if len(keys) == 0 {
			if absent := a.commitWhole(found, pos); len(absent) > 0 {
				again.shards[pos] = absent
			}
		} else if missing := a.commitNamed(found, pos, keys); len(missing) > 0 {
			again.flags[pos] = missing
		}
	}

	return again
}

// commitWhole adds every shard of the bucket at pos that has a complete aggregate, and returns the shards that have
// not.
func (a *aggregates) commitWhole(found *tally, pos int) []string {
	var absent []string

	for _, shard := range dynamoschema.ShardNames() {
		counts, ok := a.byPos[pos][shard].complete()
		if !ok {
			absent = append(absent, shard)

			continue
		}

		for flag, count := range counts {
			found.add(flag, pos, count)
		}
	}

	return absent
}

// commitNamed adds the named flags of the bucket at pos whose shard has a complete aggregate, and returns the others.
func (a *aggregates) commitNamed(found *tally, pos int, keys []string) []string {
	var missing []string

	// each shard is assembled once, however many of its flags are named
	assembled := map[string]map[string]int64{}
	whole := map[string]bool{}

	for _, key := range namedKeys(keys, dynamoschema.HoldableFlag) {
		shard := dynamoschema.Shard(key)

		counts, seen := assembled[shard]
		if !seen {
			counts, whole[shard] = a.byPos[pos][shard].complete()
			assembled[shard] = counts
		}

		if !whole[shard] {
			missing = append(missing, key)

			continue
		}

		if count, held := counts[key]; held {
			found.add(key, pos, count)
		}
	}

	return missing
}

// followUps are the keys of the further parts of the shards whose first part says that there are more, for the named
// read (which asks for the first part of each shard only).
func (a *aggregates) followUps() []item {
	var keys []item

	for pos, shards := range a.byPos {
		for shard, held := range shards {
			base, ok := held[0]
			if !ok {
				continue
			}

			for part := 1; part < int(min(base.parts, maxParts)); part++ {
				if _, have := held[part]; !have {
					keys = append(keys, keyOf(a.partitions[pos], dynamoschema.AggShardSK(shard, part)))
				}
			}
		}
	}

	return keys
}

// maxParts bounds the parts that a read follows up (an item that says more is not believed): 1,024 parts hold about
// 400 MB of totals.
const maxParts = 1024

// aggregateTasks are the reads of the aggregates of the buckets at the positions: for named flags one BatchGetItem
// chain over the first part of the shard of each flag in each bucket, for a whole set one Query of the aggregate
// partition of each bucket.
func (s *Store) aggregateTasks(
	aggs *aggregates, flagSet string, res store.Granularity, starts []time.Time, positions []int, keys []string,
	now int64,
) []func(context.Context) error {
	if len(positions) == 0 {
		return nil
	}

	each := aggs.collect(now)

	for _, pos := range positions {
		aggs.track(pos, aggregateOf(res, flagSet, starts[pos]))
	}

	if len(keys) == 0 {
		tasks := make([]func(context.Context) error, 0, len(positions))

		for _, pos := range positions {
			tasks = append(tasks, func(ctx context.Context) error {
				return s.queryAll(ctx, s.partitionQuery(aggs.partitions[pos], now), func(held item) bool {
					each(held)

					return true
				})
			})
		}

		return tasks
	}

	shards := map[string]struct{}{}
	for _, key := range namedKeys(keys, dynamoschema.HoldableFlag) {
		shards[dynamoschema.Shard(key)] = struct{}{}
	}

	wanted := make([]item, 0, len(positions)*len(shards))

	for _, pos := range positions {
		for _, shard := range slices.Sorted(maps.Keys(shards)) {
			wanted = append(wanted, keyOf(aggs.partitions[pos], dynamoschema.AggShardSK(shard, 0)))
		}
	}

	return s.batchGet(wanted, each)
}
