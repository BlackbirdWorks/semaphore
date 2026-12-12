package mongostore

import (
	"context"
	"maps"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/usagekit/mongoschema"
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

	found := map[string][]int64{}

	if mongoschema.Holdable(flagSet) && len(starts) > 0 {
		err := s.fillCounts(ctx, found, flagSet, res, from, until, keys)
		if err != nil {
			return nil, wrap("counts", err)
		}
	}

	return assemble(starts, found, keys), nil
}

// resField is the r field of the granularity, as the exporter writes it.
func resField(res store.Granularity) string {
	if res == store.Day {
		return mongoschema.ResDay
	}

	return mongoschema.ResHour
}

// bucketFilter is the filter of the buckets of a flag set and resolution in [from, until), for the named flags when
// flags is not nil: the key fields by their paths in the _id, as the helper index "read" has them.
func (s *Store) bucketFilter(flagSet string, res store.Granularity, from, until time.Time, flags []string) bson.D {
	filter := bson.D{
		{Key: mongoschema.PathSet, Value: flagSet},
		{Key: mongoschema.PathRes, Value: resField(res)},
		{Key: mongoschema.PathStart, Value: bson.D{
			{Key: opGte, Value: from.Unix()}, {Key: opLt, Value: until.Unix()},
		}},
	}

	if flags != nil {
		filter = append(filter, bson.E{Key: mongoschema.PathFlag, Value: bson.D{{Key: "$in", Value: flags}}})
	}

	return append(filter, s.notExpired()...)
}

// fillCounts reads the counts of the range into found, one slice of counts for each key, in bucket order.
func (s *Store) fillCounts(
	ctx context.Context, found map[string][]int64, flagSet string, res store.Granularity, from, until time.Time,
	keys []string,
) error {
	opts := options.Find().SetProjection(projection(fieldN))
	reader := countReader{
		found: found,
		res:   res,
		from:  from,
		step:  res.Step(),
		width: int(until.Sub(from) / res.Step()),
	}
	decode := reader.decode

	if len(keys) == 0 {
		return s.run(ctx, s.buckets, s.bucketFilter(flagSet, res, from, until, nil), opts, decode)
	}

	named := slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return !mongoschema.Holdable(key) })

	for chunk := range slices.Chunk(named, keyChunk) {
		err := s.run(ctx, s.buckets, s.bucketFilter(flagSet, res, from, until, chunk), opts, decode)
		if err != nil {
			return err
		}
	}

	return nil
}

// countReader adds the documents of a bucket range into found.
type countReader struct {
	found map[string][]int64
	from  time.Time
	step  time.Duration
	res   store.Granularity
	width int
}

// decode reads one document of the buckets collection; a document that is not the exporter's, or not in the range, is
// skipped.
func (r countReader) decode(cursor *mongo.Cursor) error {
	doc, held, err := readBucket(cursor)
	if err != nil {
		return err
	}

	start := time.Unix(doc.start, 0).UTC()
	pos := int(start.Sub(r.from) / r.step)

	if !held || doc.res != resField(r.res) || pos < 0 || pos >= r.width ||
		!start.Equal(r.from.Add(time.Duration(pos)*r.step)) {
		return nil
	}

	counts, ok := r.found[doc.flag]
	if !ok {
		counts = make([]int64, r.width)
		r.found[doc.flag] = counts
	}

	counts[pos] += doc.n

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
