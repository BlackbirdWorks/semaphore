package usage

import (
	"context"
	"slices"
	"strconv"
	"time"
)

// Result is the answer of a total.
type Result struct {
	// Counts is the count of each flag over the Period; a flag with no use in the period is absent when every flag was
	// asked for, and present with zero when it was named.
	Counts map[string]int64
	// Period is the effective period: the asked one rounded outward to whole hours (or days, see Resolution).
	Period Period
	// Resolution says which buckets answered.
	Resolution Resolution
	// Partial is true when the retention told to the reader says that a bucket of the period may have expired, so a
	// count can be too low. It is never true when no retention was told.
	Partial bool
}

// Total is the count of one flag over [from, to).
func (r *Reader) Total(ctx context.Context, flagSet, flagKey string, from, to time.Time) (int64, Result, error) {
	res, err := r.Totals(ctx, flagSet, []string{flagKey}, from, to)
	if err != nil {
		return 0, Result{}, err
	}

	return res.Counts[flagKey], res, nil
}

// Totals is the count of each named flag over [from, to); with no keys it is every flag seen in the period. Named flags
// that were not used are present with zero.
func (r *Reader) Totals(ctx context.Context, flagSet string, flagKeys []string, from, to time.Time) (Result, error) {
	chosen, err := r.planTotal(flagSet, from, to)
	if err != nil {
		return Result{}, err
	}

	keys := bucketKeys(chosen.buckets)
	out := Result{
		Counts: map[string]int64{}, Period: chosen.period, Resolution: chosen.resolution, Partial: chosen.partial,
	}

	if len(flagKeys) == 0 {
		err = r.scanAll(ctx, keys, func(_ int, counts map[string]int64) {
			for flag, count := range counts {
				out.Counts[flag] += count
			}
		})
		if err != nil {
			return Result{}, err
		}

		return out, nil
	}

	flags := slices.Compact(slices.Sorted(slices.Values(flagKeys)))

	maps, err := r.hmget(ctx, keys, flags)
	if err != nil {
		return Result{}, err
	}

	for _, flag := range flags {
		out.Counts[flag] = 0
	}

	for _, held := range maps {
		for flag, count := range held {
			out.Counts[flag] += count
		}
	}

	return out, nil
}

func bucketKeys(buckets []Bucket) []string {
	keys := make([]string, len(buckets))
	for i, held := range buckets {
		keys[i] = held.Key
	}

	return keys
}

// Point is the count of one bucket.
type Point struct {
	// Start is the first instant of the bucket (UTC).
	Start time.Time
	// Count is the count of the bucket; zero when the bucket has no use or is gone.
	Count int64
}

// SeriesResult is the answer of a series.
type SeriesResult struct {
	// Series holds, for each flag, one point per bucket of the Period, in time order, zero-filled.
	Series map[string][]Point
	// Period is the effective period: the asked one rounded outward to whole buckets.
	Period Period
	// Granularity is the size of every bucket.
	Granularity Granularity
	// Partial is true when a bucket of the period may have expired (see [Result.Partial]).
	Partial bool
}

// Series is the count of each flag in every bucket of [from, to) at the granularity, zero-filled. With no keys it
// holds every flag seen in the period. A zero cannot tell a bucket without use from a bucket that expired: see the
// package documentation and [SeriesResult.Partial].
func (r *Reader) Series(
	ctx context.Context, flagSet string, flagKeys []string, from, to time.Time, gran Granularity,
) (SeriesResult, error) {
	chosen, err := r.planSeries(flagSet, from, to, gran)
	if err != nil {
		return SeriesResult{}, err
	}

	keys := bucketKeys(chosen.buckets)
	out := SeriesResult{
		Series: map[string][]Point{}, Period: chosen.period, Granularity: gran, Partial: chosen.partial,
	}

	maps := make([]map[string]int64, len(keys))

	if len(flagKeys) == 0 {
		err = r.scanAll(ctx, keys, func(i int, counts map[string]int64) { maps[i] = counts })
	} else {
		flags := slices.Compact(slices.Sorted(slices.Values(flagKeys)))
		maps, err = r.hmget(ctx, keys, flags)

		for _, flag := range flags {
			out.Series[flag] = make([]Point, len(keys))
		}
	}

	if err != nil {
		return SeriesResult{}, err
	}

	for i, held := range maps {
		for flag, count := range held {
			points := out.Series[flag]
			if points == nil {
				points = make([]Point, len(keys))
				out.Series[flag] = points
			}

			points[i].Count = count
		}
	}

	for _, points := range out.Series {
		for i := range points {
			points[i].Start = chosen.buckets[i].Start
		}
	}

	return out, nil
}

// LastUsed is the last use of each flag. Flags that were never seen, or whose entry the writer pruned, are absent.
// With no keys it is every flag in the store (a ZSCAN, a page of 1,000 at a time).
func (r *Reader) LastUsed(ctx context.Context, flagSet string, flagKeys []string) (map[string]time.Time, error) {
	lastKey := r.layout.LastKey(flagSet)
	out := map[string]time.Time{}

	if len(flagKeys) == 0 {
		return out, r.zscanAll(ctx, lastKey, out)
	}

	flags := slices.Compact(slices.Sorted(slices.Values(flagKeys)))

	return out, r.zmscore(ctx, lastKey, flags, func(flag string, at time.Time) { out[flag] = at })
}

// Unused is a page of flags last used before an instant.
type Unused struct {
	// Flags are the flags of the page, oldest use first (then by name).
	Flags []FlagLast
	// Next is the offset to pass for the following page; zero when this was the last page.
	Next int
}

// FlagLast is a flag and its last use.
type FlagLast struct {
	LastUsed time.Time
	Flag     string
}

// UnusedSince lists flags whose last use is before since, oldest first, limit of them from the offset. Only flags
// used at least once and not yet pruned by the writer can be listed: a flag that was never evaluated is not in the
// store, see [Reader.NeverUsed]. The offset is a position in the list as it is now: flags used between two calls
// shift it.
func (r *Reader) UnusedSince(ctx context.Context, flagSet string, since time.Time, offset, limit int) (Unused, error) {
	if limit <= 0 {
		limit = scanCount
	}

	offset = max(offset, 0)
	bound := "(" + strconv.FormatInt(since.UTC().Unix(), 10)

	// one more than the page tells whether a next page exists
	cmd := r.client.B().Zrangebyscore().Key(r.layout.LastKey(flagSet)).Min("-inf").Max(bound).Withscores().
		Limit(int64(offset), int64(limit)+1).Build()

	scores, err := r.client.Do(ctx, cmd).AsZScores()
	if err != nil {
		return Unused{}, storeErr(err)
	}

	out := Unused{}

	if len(scores) > limit {
		scores = scores[:limit]
		out.Next = offset + limit
	}

	for _, entry := range scores {
		out.Flags = append(out.Flags, FlagLast{Flag: entry.Member, LastUsed: time.Unix(int64(entry.Score), 0).UTC()})
	}

	return out, nil
}

// NeverUsed returns the flags of known that the store has no last use for: never evaluated, or pruned after the
// writer's retention.
func (r *Reader) NeverUsed(ctx context.Context, flagSet string, known []string) ([]string, error) {
	seen, err := r.LastUsed(ctx, flagSet, known)
	if err != nil {
		return nil, err
	}

	var never []string

	for _, flag := range slices.Compact(slices.Sorted(slices.Values(known))) {
		if _, ok := seen[flag]; !ok {
			never = append(never, flag)
		}
	}

	return never, nil
}
