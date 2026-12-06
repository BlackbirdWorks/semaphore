package mongostore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// errShape is the reason of a document that has not the shape of the exporter's; it never reaches the caller.
var errShape = errors.New("document shape")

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
			{Key: "$gte", Value: from.Unix()}, {Key: "$lt", Value: until.Unix()},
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
	opts := options.Find().SetProjection(projection(mongoschema.FieldN))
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

// decode reads one document of the buckets collection.
func (r countReader) decode(cursor *mongo.Cursor) error {
	var doc bucketDoc

	err := cursor.Decode(&doc)
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	id := doc.ID
	if id.S == nil || id.R == nil || id.B == nil || id.F == nil || doc.N == nil {
		return errShape
	}

	start := time.Unix(*id.B, 0).UTC()
	pos := int(start.Sub(r.from) / r.step)

	if !mongoschema.Holdable(*id.F) || *id.R != resField(r.res) || pos < 0 || pos >= r.width ||
		!start.Equal(r.from.Add(time.Duration(pos)*r.step)) {
		return nil // not a bucket of the range, or of a key the exporter writes none of
	}

	counts, ok := r.found[*id.F]
	if !ok {
		counts = make([]int64, r.width)
		r.found[*id.F] = counts
	}

	counts[pos] += *doc.N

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
