package dynamodbstore

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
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

// partitionOf is the partition key of the bucket that starts at start.
func partitionOf(res store.Granularity, flagSet string, start time.Time) string {
	if res == store.Day {
		return dynamoschema.DayPK(flagSet, start)
	}

	return dynamoschema.HourPK(flagSet, start)
}

// fillCounts reads the counts of the buckets into found.
func (s *Store) fillCounts(
	ctx context.Context, found *tally, flagSet string, res store.Granularity, starts []time.Time, keys []string,
) error {
	now := s.instant()
	position := make(map[string]int, len(starts))

	for pos, start := range starts {
		position[partitionOf(res, flagSet, start)] = pos
	}

	var tasks []func(context.Context) error

	if len(keys) == 0 {
		for partition, pos := range position {
			tasks = append(tasks, func(ctx context.Context) error {
				return s.queryAll(ctx, s.partitionQuery(partition, now), func(held item) bool {
					if got, ok := readBucket(held, partition, now); ok {
						found.add(got.flag, pos, got.n)
					}

					return true
				})
			})
		}

		return runAll(ctx, tasks)
	}

	each := func(held item) {
		partition, _ := text(held, dynamoschema.AttrPK)

		pos, ok := position[partition]
		if !ok {
			return
		}

		if got, valid := readBucket(held, partition, now); valid {
			found.add(got.flag, pos, got.n)
		}
	}

	named := namedKeys(keys)
	wanted := make([]item, 0, len(named)*len(starts))

	for _, start := range starts {
		partition := partitionOf(res, flagSet, start)

		for _, key := range named {
			wanted = append(wanted, keyOf(partition, key))
		}
	}

	return runAll(ctx, s.batchGet(wanted, each))
}

// namedKeys is the keys that can be stored, without repeats (DynamoDB refuses a request that names a key twice).
func namedKeys(keys []string) []string {
	named := slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return !dynamoschema.HoldableFlag(key) })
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
