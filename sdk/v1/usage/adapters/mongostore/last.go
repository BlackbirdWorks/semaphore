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

// lastFilter is the filter of the last uses of a flag set, of the named flags when flags is not nil.
func (s *Store) lastFilter(flagSet string, flags []string) bson.D {
	filter := bson.D{{Key: mongoschema.PathSet, Value: flagSet}}

	if flags != nil {
		filter = append(filter, bson.E{Key: mongoschema.PathFlag, Value: bson.D{{Key: "$in", Value: flags}}})
	}

	return append(filter, s.notExpired()...)
}

func (l lastRead) entry() store.KeyLastUsed {
	return store.KeyLastUsed{Key: l.flag, At: time.Unix(l.secs, 0).UTC(), Seen: true}
}

// LastUsed implements [store.Store].
func (s *Store) LastUsed(ctx context.Context, flagSet string, keys []string) ([]store.KeyLastUsed, error) {
	ctx, cancel := s.bound(ctx)
	defer cancel()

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
		found, err := readLast(cursor)
		if err != nil {
			return err
		}

		if found.held {
			seen[found.flag] = found.entry().At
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
