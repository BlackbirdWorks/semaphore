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

// Counts implements [store.Store].
func (s *Store) Counts(
	ctx context.Context, flagSet string, res store.Granularity, from, until time.Time, keys []string,
) ([]store.KeySeries, error) {
	ctx, cancel := s.bound(ctx)
	defer cancel()

	if res != store.Hour && res != store.Day {
		return nil, wrap("counts", store.ErrInvalidGranularity)
	}

	// the usage client refuses an empty or reversed period first; a direct caller gets [store.ErrInvalidPeriod], never
	// a panic
	if !from.Before(until) {
		return nil, wrap("counts", store.ErrInvalidPeriod)
	}

	from, until = res.Align(from, until)
	step := res.Step()
	starts := make([]time.Time, 0, int(until.Sub(from)/step))

	for at := from; at.Before(until); at = at.Add(step) {
		starts = append(starts, at)
	}

	found := &tally{counts: map[string][]int64{}, width: len(starts)}

	if dynamoschema.HoldableSet(flagSet) && len(starts) > 0 {
		err := s.fillCounts(ctx, found, flagSet, res, starts, keys)
		if err != nil {
			return nil, wrap("counts", err)
		}
	}

	return assemble(starts, found.counts, keys), nil
}

// tally collects the counts that the parallel reads find: one slice for each flag, in bucket order.
type tally struct {
	counts map[string][]int64
	width  int
	mu     sync.Mutex
}

func (t *tally) add(flag string, pos int, count int64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	held, ok := t.counts[flag]
	if !ok {
		held = make([]int64, t.width)
		t.counts[flag] = held
	}

	held[pos] += count
}

// partitionOf is the partition key of the counters of the writers in one shard of the bucket that starts at start, and
// legacyOf the one of the counters that all writers shared (earlier versions: still read, never written).
func partitionOf(res store.Granularity, flagSet string, start time.Time, shard string) string {
	if res == store.Day {
		return dynamoschema.DayPK(flagSet, start, shard)
	}

	return dynamoschema.HourPK(flagSet, start, shard)
}

func legacyOf(res store.Granularity, flagSet string, start time.Time) string {
	if res == store.Day {
		return dynamoschema.LegacyDayPK(flagSet, start)
	}

	return dynamoschema.LegacyHourPK(flagSet, start)
}

// fillCounts reads the counts of the buckets into found. A bucket that the roll-up may have folded (see
// [dynamoschema.FirstPassAt]) is read from the aggregate items of its shards: one item for a named flag, and for a
// whole set one Query of the aggregate partition. A shard whose aggregate is missing or not complete (not every part
// of one write has reached this region) is read from the packed items instead, for the flags asked for; so is every
// shard of a younger bucket. The count of a flag read from the packed items is the sum of the totals of the writers
// (the maps of the items of the partition of its shard) and of the shared item of earlier versions, if there is one.
// No answer depends on a marker: each unit that a read trusts is one item.
func (s *Store) fillCounts(
	ctx context.Context, found *tally, flagSet string, res store.Granularity, starts []time.Time, keys []string,
) error {
	now := s.instant()

	var young, old []int

	for pos, start := range starts {
		if folded(res, start, now) {
			old = append(old, pos)
		} else {
			young = append(young, pos)
		}
	}

	aggs := newAggregates()
	tasks := s.packedTasks(found, flagSet, res, starts, young, keys, now)
	tasks = append(tasks, s.aggregateTasks(aggs, flagSet, res, starts, old, keys, now)...)

	err := runAll(ctx, tasks)
	if err != nil {
		return err
	}

	if len(keys) > 0 {
		err = runAll(ctx, s.batchGet(aggs.followUps(), aggs.collect(now)))
		if err != nil {
			return err
		}
	}

	again := aggs.commit(found, old, keys)

	var rest []func(context.Context) error

	for _, pos := range slices.Sorted(maps.Keys(again.flags)) {
		rest = append(rest, s.packedTasks(found, flagSet, res, starts, []int{pos}, again.flags[pos], now)...)
	}

	for _, pos := range slices.Sorted(maps.Keys(again.shards)) {
		rest = append(rest, s.shardsTasks(found, flagSet, res, starts[pos], pos, again.shards[pos], now)...)
	}

	return runAll(ctx, rest)
}

// packedTasks are the reads of the packed items (and of the shared items of earlier versions) of the buckets at the
// positions.
func (s *Store) packedTasks(
	found *tally, flagSet string, res store.Granularity, starts []time.Time, positions []int, keys []string, now int64,
) []func(context.Context) error {
	var tasks []func(context.Context) error

	if len(keys) == 0 {
		for _, pos := range positions {
			tasks = append(tasks, s.wholeBucket(found, flagSet, res, starts[pos], pos, now)...)
		}

		return tasks
	}

	legacy := make(map[string]int, len(positions))
	named := namedKeys(keys, dynamoschema.HoldableFlag)
	byShard := map[string][]string{}

	for _, key := range named {
		shard := dynamoschema.Shard(key)
		byShard[shard] = append(byShard[shard], key)
	}

	shards := slices.Sorted(maps.Keys(byShard))
	wanted := make([]item, 0, len(named)*len(positions))

	for _, pos := range positions {
		start := starts[pos]
		legacy[legacyOf(res, flagSet, start)] = pos

		for _, key := range named {
			wanted = append(wanted, keyOf(legacyOf(res, flagSet, start), key))
		}

		for _, shard := range shards {
			tasks = append(tasks, s.shardRead(found, partitionOf(res, flagSet, start, shard), byShard[shard], pos, now))
		}
	}

	each := func(held item) {
		partition, _ := text(held, dynamoschema.AttrPK)

		pos, ok := legacy[partition]
		if !ok {
			return
		}

		if got, valid := readBucket(held, partition, now); valid {
			found.add(got.flag, pos, got.n)
		}
	}

	return append(tasks, s.batchGet(wanted, each)...)
}

// shardsTasks reads every flag of the given shards of one bucket from the packed items: one query for each shard
// partition and one of the shared partition of earlier versions (of which only the flags of those shards count).
func (s *Store) shardsTasks(
	found *tally, flagSet string, res store.Granularity, start time.Time, pos int, shards []string, now int64,
) []func(context.Context) error {
	legacy := legacyOf(res, flagSet, start)
	wanted := make(map[string]bool, len(shards))
	tasks := make([]func(context.Context) error, 0, len(shards)+1)

	for _, shard := range shards {
		wanted[shard] = true
		tasks = append(tasks, s.shardRead(found, partitionOf(res, flagSet, start, shard), nil, pos, now))
	}

	return append(tasks, func(ctx context.Context) error {
		return s.queryAll(ctx, s.partitionQuery(legacy, now), func(held item) bool {
			if got, ok := readBucket(held, legacy, now); ok && wanted[dynamoschema.Shard(got.flag)] {
				found.add(got.flag, pos, got.n)
			}

			return true
		})
	})
}

// wholeBucket reads every flag of one bucket: one query for each of the 256 shard partitions (each pages through all
// the items of the writers in it) and one of the shared partition of earlier versions. They are tasks of [runAll], so
// at most [maxParallel] run at once and a cancelled context stops the rest.
func (s *Store) wholeBucket(
	found *tally, flagSet string, res store.Granularity, start time.Time, pos int, now int64,
) []func(context.Context) error {
	legacy := legacyOf(res, flagSet, start)
	tasks := make([]func(context.Context) error, 0, dynamoschema.Shards+1)

	for _, shard := range dynamoschema.ShardNames() {
		tasks = append(tasks, s.shardRead(found, partitionOf(res, flagSet, start, shard), nil, pos, now))
	}

	return append(tasks, func(ctx context.Context) error {
		return s.queryAll(ctx, s.partitionQuery(legacy, now), func(held item) bool {
			if got, ok := readBucket(held, legacy, now); ok {
				found.add(got.flag, pos, got.n)
			}

			return true
		})
	})
}

// shardRead reads the totals of the writers in one shard partition of one bucket: one query (and the pages that follow
// it) that sums every entry of the map of every item. With flags named, only those are added, and the query projects
// the entries of those flags (which cuts the bytes that come back, not the read units: DynamoDB bills the size of the
// items it reads). With none, every flag is added.
func (s *Store) shardRead(
	found *tally, partition string, flags []string, pos int, now int64,
) func(context.Context) error {
	var wanted map[string]bool

	query := s.partitionQuery(partition, now)

	if len(flags) > 0 {
		wanted = make(map[string]bool, len(flags))
		for _, flag := range flags {
			wanted[flag] = true
		}

		projectFlags(query, flags)
	}

	return func(ctx context.Context) error {
		return s.queryAll(ctx, query, func(held item) bool {
			for flag, count := range readPacked(held, partition, now) {
				if wanted == nil || wanted[flag] {
					found.add(flag, pos, count)
				}
			}

			return true
		})
	}
}

// namedKeys is the keys that can be stored, without repeats (DynamoDB refuses a request that names a key twice).
func namedKeys(keys []string, holdable func(string) bool) []string {
	named := slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return !holdable(key) })
	slices.Sort(named)

	return slices.Compact(named)
}

func keyOf(partition, sort string) item {
	return item{dynamoschema.AttrPK: strAttr(partition), dynamoschema.AttrSK: strAttr(sort)}
}

// assemble makes the zero-filled series of the keys (or of every key found when keys is empty, sorted).
func assemble(starts []time.Time, found map[string][]int64, keys []string) []store.KeySeries {
	if len(keys) == 0 {
		keys = slices.Sorted(maps.Keys(found))
	}

	out := make([]store.KeySeries, len(keys))

	for pos, key := range keys {
		series := store.KeySeries{Key: key, Buckets: make([]store.Bucket, len(starts))}
		counts := found[key]

		for i, start := range starts {
			series.Buckets[i].Start = start
			if counts != nil {
				series.Buckets[i].Count = counts[i]
			}
		}

		out[pos] = series
	}

	return out
}
