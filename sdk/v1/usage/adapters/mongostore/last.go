package mongostore

import (
	"context"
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

// lastFilter is the filter of the last uses of a flag set, of the named flags when flags is not nil.
func (s *Store) lastFilter(flagSet string, flags []string) bson.D {
	filter := bson.D{{Key: mongoschema.PathSet, Value: flagSet}}

	if flags != nil {
		filter = append(filter, bson.E{Key: mongoschema.PathFlag, Value: bson.D{{Key: "$in", Value: flags}}})
	}

	return append(filter, s.notExpired()...)
}

// readLast decodes a document of the last use collection into its flag and use time. A document of a name that the
// exporter never writes is reported as not held.
func readLast(cursor *mongo.Cursor) (flag string, at int64, held bool, err error) {
	var doc lastDoc

	err = cursor.Decode(&doc)
	if err != nil {
		return "", 0, false, fmt.Errorf("%w", err)
	}

	if doc.ID.S == nil || doc.ID.F == nil || doc.At == nil {
		return "", 0, false, errShape
	}

	return *doc.ID.F, *doc.At, mongoschema.Holdable(*doc.ID.F), nil
}

// LastUsed implements [store.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	seen := map[string]time.Time{}

	if mongoschema.Holdable(flagSet) {
		err := s.fillLast(ctx, seen, flagSet, keys)
		if err != nil {
			return nil, wrap("last used", err)
		}
	}

	if len(keys) == 0 {
		out := make([]store.KeyLastUsed, 0, len(seen))

		for _, key := range slices.Sorted(maps.Keys(seen)) {
			out = append(out, store.KeyLastUsed{Key: key, At: seen[key], Seen: true})
		}

		return out, nil
	}

	out := make([]store.KeyLastUsed, len(keys))

	for i, key := range keys {
		at, ok := seen[key]
		out[i] = store.KeyLastUsed{Key: key, At: at, Seen: ok}
	}

	return out, nil
}

// fillLast reads the last uses into seen.
func (s *Store) fillLast(ctx context.Context, seen map[string]time.Time, flagSet string, keys []string) error {
	opts := options.Find().SetProjection(projection(mongoschema.FieldAt))
	decode := func(cursor *mongo.Cursor) error {
		flag, at, held, err := readLast(cursor)
		if err != nil {
			return err
		}

		if held {
			seen[flag] = time.Unix(at, 0).UTC()
		}

		return nil
	}

	if len(keys) == 0 {
		return s.run(ctx, s.last, s.lastFilter(flagSet, nil), opts, decode)
	}

	named := slices.DeleteFunc(slices.Clone(keys), func(key string) bool { return !mongoschema.Holdable(key) })

	for chunk := range slices.Chunk(named, keyChunk) {
		err := s.run(ctx, s.last, s.lastFilter(flagSet, chunk), opts, decode)
		if err != nil {
			return err
		}
	}

	return nil
}
