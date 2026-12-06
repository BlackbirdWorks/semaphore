package postgres

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Counts implements [store.Store].
func (s *Store) Counts(
	ctx context.Context, flagSet string, res store.Granularity, from, until time.Time, keys []string,
) ([]store.KeySeries, error) {
	if res != store.Hour && res != store.Day {
		return nil, wrap("counts", store.ErrInvalidGranularity)
	}

	from, until = res.Align(from, until)
	step := res.Step()
	starts := make([]time.Time, 0, int(until.Sub(from)/step))

	for at := from; at.Before(until); at = at.Add(step) {
		starts = append(starts, at)
	}

	found := map[string][]int64{}

	if holdable(flagSet) && len(starts) > 0 {
		err := s.fillCounts(ctx, found, flagSet, res, from, until, keys)
		if err != nil {
			return nil, wrap("counts", err)
		}
	}

	return assemble(starts, found, keys), nil
}

// fillCounts reads the counts of the range into found, one slice of counts for each key, in bucket order.
func (s *Store) fillCounts(
	ctx context.Context, found map[string][]int64, flagSet string, res store.Granularity, from, until time.Time,
	keys []string,
) error {
	step := res.Step()
	width := int(until.Sub(from) / step)
	args := []any{flagSet, int16(res), from, until, s.instant()}
	sql := "SELECT flag, bucket_start, n FROM " + s.buckets +
		" WHERE flag_set = $1 AND res = $2 AND bucket_start >= $3 AND bucket_start < $4 AND expires_at > $5"

	visit := func(rows pgx.Rows) error {
		var (
			flag  string
			start time.Time
			n     int64
		)

		err := rows.Scan(&flag, &start, &n)
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		at := int(start.Sub(from) / step)
		if at < 0 || at >= width || !start.Equal(from.Add(time.Duration(at)*step)) {
			return nil // not a bucket of the range: the exporter writes none
		}

		counts, ok := found[flag]
		if !ok {
			counts = make([]int64, width)
			found[flag] = counts
		}

		counts[at] += n

		return nil
	}

	if len(keys) == 0 {
		return s.run(ctx, sql, args, visit)
	}

	named := slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return !holdable(key) })

	for chunk := range slices.Chunk(named, keyChunk) {
		err := s.run(ctx, sql+" AND flag = ANY($6)", append(slices.Clone(args), chunk), visit)
		if err != nil {
			return err
		}
	}

	return nil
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
