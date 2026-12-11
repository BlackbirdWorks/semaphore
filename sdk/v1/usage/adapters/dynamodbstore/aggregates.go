package dynamodbstore

import (
	"context"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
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

// bucketAggregate is what the reads found of the aggregates of one bucket: its marker, and the count of each flag.
// Nothing is added to the answer until the marker is known: a bucket without a usable one is read from packed items.
type bucketAggregate struct {
	counts map[string]int64
	marker Marker
}

// aggregates collects what the parallel reads find of the aggregates, for each position of the answer.
type aggregates struct {
	byPos map[int]*bucketAggregate
	mu    sync.Mutex
}

func (a *aggregates) at(pos int) *bucketAggregate {
	held, ok := a.byPos[pos]
	if !ok {
		held = &bucketAggregate{counts: map[string]int64{}}
		a.byPos[pos] = held
	}

	return held
}

// take records one item of the aggregate partition of the bucket at pos: the marker, or the aggregate of a flag.
func (a *aggregates) take(pos int, partition string, held item, now int64) {
	sortKey, ok := text(held, dynamoschema.AttrSK)
	key, okPK := text(held, dynamoschema.AttrPK)

	if !ok || !okPK || key != partition || !live(held, now) {
		return
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if sortKey == dynamoschema.MarkerSK {
		a.at(pos).marker = markerOf(held)

		return
	}

	flag, isFlag := dynamoschema.FlagOfAggSK(sortKey)
	count, okN := number(held, dynamoschema.AttrN)

	if isFlag && okN && count >= 0 && dynamoschema.HoldableFlag(flag) {
		a.at(pos).counts[flag] = count
	}
}

// readAgain is what has to be read from the packed items after the aggregates were taken: whole buckets (no marker,
// or a partition with fewer flag items than the marker says) and flags of the buckets that have one.
type readAgain struct {
	partial map[int][]string
	missing []int
}

// commit adds the aggregates of the buckets that have a marker to the answer, whatever its age (an aggregate only
// grows: the sum of a fold never goes down, and nothing deletes one). It returns the positions of the buckets that have
// to be read from the packed items: those with no marker, and for a whole set those whose partition holds fewer flag
// items than the marker says (the aggregates have not all reached this region). For the named flags (keys) it returns
// the flags of the other buckets that have no aggregate while the marker is not confirmed: the aggregate may not have
// reached this region, or the flag may have been counted by late records only, so its packed items are read.
func (a *aggregates) commit(found *tally, positions []int, keys []string) readAgain {
	again := readAgain{partial: map[int][]string{}}
	named := namedKeys(keys, dynamoschema.HoldableFlag)

	for _, pos := range positions {
		held := a.byPos[pos]
		if held == nil || !held.marker.Found || (len(keys) == 0 && int64(len(held.counts)) < held.marker.Items) {
			again.missing = append(again.missing, pos)

			continue
		}

		for flag, count := range held.counts {
			found.add(flag, pos, count)
		}

		if held.marker.Confirmed {
			continue
		}

		for _, key := range named {
			if _, ok := held.counts[key]; !ok {
				again.partial[pos] = append(again.partial[pos], key)
			}
		}
	}

	return again
}

// aggregateTasks are the reads of the aggregates of the buckets at the positions: for named flags one BatchGetItem
// chain over the marker and the flag items of every bucket, for a whole set one Query of the aggregate partition of
// each bucket (its marker is its first item).
func (s *Store) aggregateTasks(
	aggs *aggregates, flagSet string, res store.Granularity, starts []time.Time, positions []int, keys []string,
	now int64,
) []func(context.Context) error {
	if len(positions) == 0 {
		return nil
	}

	if len(keys) == 0 {
		tasks := make([]func(context.Context) error, 0, len(positions))

		for _, pos := range positions {
			partition := aggregateOf(res, flagSet, starts[pos])

			tasks = append(tasks, func(ctx context.Context) error {
				return s.queryAll(ctx, s.partitionQuery(partition, now), func(held item) bool {
					aggs.take(pos, partition, held, now)

					return true
				})
			})
		}

		return tasks
	}

	named := namedKeys(keys, dynamoschema.HoldableFlag)
	byPartition := make(map[string]int, len(positions))
	wanted := make([]item, 0, len(positions)*(len(named)+1))

	for _, pos := range positions {
		partition := aggregateOf(res, flagSet, starts[pos])
		byPartition[partition] = pos

		wanted = append(wanted, keyOf(partition, dynamoschema.MarkerSK))

		for _, key := range named {
			wanted = append(wanted, keyOf(partition, dynamoschema.AggSK(key)))
		}
	}

	return s.batchGet(wanted, func(held item) {
		partition, _ := text(held, dynamoschema.AttrPK)
		if pos, ok := byPartition[partition]; ok {
			aggs.take(pos, partition, held, now)
		}
	})
}
