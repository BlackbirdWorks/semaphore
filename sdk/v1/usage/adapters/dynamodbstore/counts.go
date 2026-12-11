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

// partitionOf is the partition key of the counters of the writers of the bucket that starts at start, and legacyOf the
// one of the counters that all writers shared (earlier versions: still read, never written).
func partitionOf(res store.Granularity, flagSet string, start time.Time) string {
	if res == store.Day {
		return dynamoschema.DayPK(flagSet, start)
	}

	return dynamoschema.HourPK(flagSet, start)
}

func legacyOf(res store.Granularity, flagSet string, start time.Time) string {
	if res == store.Day {
		return dynamoschema.LegacyDayPK(flagSet, start)
	}

	return dynamoschema.LegacyHourPK(flagSet, start)
}

// fillCounts reads the counts of the buckets into found. The count of a flag in a bucket is the sum of the totals of
// the writers (one item each) and of the shared item of earlier versions, if there is one.
func (s *Store) fillCounts(
	ctx context.Context, found *tally, flagSet string, res store.Granularity, starts []time.Time, keys []string,
) error {
	now := s.instant()

	var tasks []func(context.Context) error

	if len(keys) == 0 {
		for pos, start := range starts {
			tasks = append(tasks, s.wholeBucket(found, flagSet, res, start, pos, now)...)
		}

		return runAll(ctx, tasks)
	}

	legacy := make(map[string]int, len(starts))
	named := namedKeys(keys, dynamoschema.LegacyHoldableFlag)
	wanted := make([]item, 0, len(named)*len(starts))

	for pos, start := range starts {
		legacy[legacyOf(res, flagSet, start)] = pos
		partition := partitionOf(res, flagSet, start)

		for _, key := range named {
			wanted = append(wanted, keyOf(legacyOf(res, flagSet, start), key))
			tasks = append(tasks, s.oneFlag(found, partition, key, pos, now))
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

	return runAll(ctx, append(tasks, s.batchGet(wanted, each)...))
}

// wholeBucket reads every flag of one bucket: one query of the partition of the writers (it pages through all of
// their items) and one of the shared partition of earlier versions.
func (s *Store) wholeBucket(
	found *tally, flagSet string, res store.Granularity, start time.Time, pos int, now int64,
) []func(context.Context) error {
	partition, legacy := partitionOf(res, flagSet, start), legacyOf(res, flagSet, start)

	return []func(context.Context) error{
		func(ctx context.Context) error {
			return s.queryAll(ctx, s.partitionQuery(partition, now), func(held item) bool {
				if got, ok := readWriterBucket(held, partition, now); ok {
					found.add(got.flag, pos, got.n)
				}

				return true
			})
		},
		func(ctx context.Context) error {
			return s.queryAll(ctx, s.partitionQuery(legacy, now), func(held item) bool {
				if got, ok := readBucket(held, legacy, now); ok {
					found.add(got.flag, pos, got.n)
				}

				return true
			})
		},
	}
}

// oneFlag reads the writers of one flag in one bucket: one query of a key range, which holds the writers of that
// flag (and, rarely, the writers of another flag whose key starts with this one and a "#": those are skipped).
func (s *Store) oneFlag(found *tally, partition, flag string, pos int, now int64) func(context.Context) error {
	return func(ctx context.Context) error {
		return s.queryAll(ctx, s.flagQuery(partition, flag, now), func(held item) bool {
			if got, ok := readWriterBucket(held, partition, now); ok && got.flag == flag {
				found.add(got.flag, pos, got.n)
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
