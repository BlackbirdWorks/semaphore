package dynamodbstore

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/dynamoitems"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// readAgain is what has to be read from the packed items after the aggregates were taken: for a whole set the shards
// of each bucket that have no complete aggregate, for named flags the flags of such shards.
type readAgain struct {
	flags  map[int][]string
	shards map[int][]string
}

// commit adds the shards that have a complete aggregate to the answer (a flag that the item does not list is zero:
// the item lists every flag of its shard as of its fold) and returns what is left to read from the packed items.
func commit(aggs *dynamoitems.Aggregates, found *tally, positions []int, keys []string) readAgain {
	again := readAgain{flags: map[int][]string{}, shards: map[int][]string{}}

	for _, pos := range positions {
		if len(keys) == 0 {
			if absent := commitWhole(aggs, found, pos); len(absent) > 0 {
				again.shards[pos] = absent
			}
		} else if missing := commitNamed(aggs, found, pos, keys); len(missing) > 0 {
			again.flags[pos] = missing
		}
	}

	return again
}

// commitWhole adds every shard of the bucket at pos that has a complete aggregate, and returns the shards that have
// not.
func commitWhole(aggs *dynamoitems.Aggregates, found *tally, pos int) []string {
	var absent []string

	for _, shard := range dynamoschema.ShardNames() {
		counts, ok := aggs.ByPos[pos][shard].Complete()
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
func commitNamed(aggs *dynamoitems.Aggregates, found *tally, pos int, keys []string) []string {
	var missing []string

	// each shard is assembled once, however many of its flags are named
	assembled := map[string]map[string]int64{}
	whole := map[string]bool{}

	for _, key := range namedKeys(keys, dynamoschema.HoldableFlag) {
		shard := dynamoschema.Shard(key)

		counts, seen := assembled[shard]
		if !seen {
			counts, whole[shard] = aggs.ByPos[pos][shard].Complete()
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
func followUps(aggs *dynamoitems.Aggregates) []item {
	var keys []item

	for pos, shards := range aggs.ByPos {
		for shard, held := range shards {
			base, ok := held[0]
			if !ok {
				continue
			}

			for part := 1; part < int(min(base.Parts, maxParts)); part++ {
				if _, have := held[part]; !have {
					keys = append(keys, dynamoitems.KeyOf(aggs.Partitions[pos], dynamoschema.AggShardSK(shard, part)))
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
	aggs *dynamoitems.Aggregates,
	flagSet string,
	res store.Granularity,
	starts []time.Time,
	positions []int,
	keys []string,
	now int64,
) []func(context.Context) error {
	if len(positions) == 0 {
		return nil
	}

	each := aggs.Collect(now)

	for _, pos := range positions {
		aggs.Track(pos, dynamoitems.AggregateOf(res, flagSet, starts[pos]))
	}

	if len(keys) == 0 {
		tasks := make([]func(context.Context) error, 0, len(positions))

		for _, pos := range positions {
			tasks = append(tasks, func(ctx context.Context) error {
				return s.items.QueryAll(ctx, s.items.PartitionQuery(aggs.Partitions[pos], now), func(held item) bool {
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
			wanted = append(wanted, dynamoitems.KeyOf(aggs.Partitions[pos], dynamoschema.AggShardSK(shard, 0)))
		}
	}

	return s.items.BatchGet(wanted, each)
}
