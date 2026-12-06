package mongostore

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// firstCursorAt is the last use before every entry: the first page starts after (-1, "").
const firstCursorAt = int64(-1)

// collationSimple is the collation of the "scan" helper index: bytewise. The query names it too, or the index would
// not serve it.
const collationSimple = "simple"

// scanFilter is the filter of the last uses of a flag set that come after (afterAt, afterKey) in the order (last use,
// flag) and before the instant. The range on the last use is the bound of the index; the flag condition cuts the
// entries of the same second that the cursor has passed.
func (s *Store) scanFilter(flagSet string, before, afterAt int64, afterKey string) bson.D {
	return bson.D{
		{Key: mongoschema.PathSet, Value: flagSet},
		{Key: mongoschema.FieldAt, Value: bson.D{{Key: "$gte", Value: afterAt}, {Key: "$lt", Value: before}}},
		{Key: "$and", Value: bson.A{
			bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: mongoschema.FieldAt, Value: bson.D{{Key: "$gt", Value: afterAt}}}},
				bson.D{{Key: mongoschema.PathFlag, Value: bson.D{{Key: "$gt", Value: afterKey}}}},
			}}},
			s.notExpired(),
		}},
	}
}

// scanOptions orders by (last use, flag) with the simple collation, one more document than the size.
func scanOptions(size int) *options.FindOptionsBuilder {
	return options.Find().
		SetProjection(projection(mongoschema.FieldAt)).
		SetSort(bson.D{{Key: mongoschema.FieldAt, Value: 1}, {Key: mongoschema.PathFlag, Value: 1}}).
		SetCollation(&options.Collation{Locale: collationSimple}).
		SetLimit(int64(size) + 1)
}

// Scan implements [store.Store]. The cursor names the last entry of the previous page by (last use, flag), and the
// next page is the keyset (last use, flag) > cursor, so a write between two pages moves no other entry; every page is
// one query on the index of (flag set, last use, flag).
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	limit, err := page.Size()
	if err != nil {
		return store.KeyPage{}, wrap("scan", err)
	}

	afterAt, afterKey := firstCursorAt, ""

	if page.Cursor != "" {
		afterAt, afterKey, err = store.ParseCursor(flagSet, page.Cursor)
		if err != nil {
			return store.KeyPage{}, wrap("scan", err)
		}

		if !mongoschema.Holdable(afterKey) {
			return store.KeyPage{}, wrap("scan", store.ErrInvalidPage)
		}
	}

	if !mongoschema.Holdable(flagSet) {
		return store.KeyPage{}, nil
	}

	entries, err := s.collect(ctx, flagSet, before.UTC().Unix(), limit, afterAt, afterKey)
	if err != nil {
		return store.KeyPage{}, wrap("scan", err)
	}

	out := store.KeyPage{}

	// one more than the page tells whether a next page exists
	if len(entries) > limit {
		entries = entries[:limit]
		last := entries[limit-1]
		out.Next = store.EncodeCursor(flagSet, last.At.Unix(), last.Key)
	}

	out.Keys = entries

	return out, nil
}

// collect reads limit+1 entries after the position. A document of a name that the exporter never writes is skipped, so
// when a query holds one it is asked again from the position of the last document it read, until the entries are
// found or the collection has no more.
func (s *Store) collect(
	ctx context.Context, flagSet string, before int64, limit int, afterAt int64, afterKey string,
) ([]store.KeyLastUsed, error) {
	var entries []store.KeyLastUsed

	for {
		read, want := 0, limit+1-len(entries)

		err := s.run(ctx, s.last, s.scanFilter(flagSet, before, afterAt, afterKey), scanOptions(want-1),
			func(cursor *mongo.Cursor) error {
				flag, at, held, readErr := readLast(cursor)
				if readErr != nil {
					return readErr
				}

				read++
				afterAt, afterKey = at, flag

				if held {
					entries = append(entries, store.KeyLastUsed{Key: flag, At: time.Unix(at, 0).UTC(), Seen: true})
				}

				return nil
			})
		if err != nil {
			return nil, err
		}

		// enough entries is the answer; a query that gave fewer documents than it asked for means no more are left
		if len(entries) > limit || read < want {
			return entries, nil
		}
	}
}
