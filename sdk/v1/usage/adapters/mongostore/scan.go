package mongostore

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/usagekit/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// firstCursorAt is the last use before every entry: the first page starts after (-1, "").
const firstCursorAt = int64(-1)

// collationSimple is the collation of the "scan" helper index: bytewise. The query names it too, or the index would
// not serve it.
const collationSimple = "simple"

// The BSON types that the scan query asks for, so that every document it returns has a flag name and a use time of
// a type that a read takes (a double only when it is whole, which the query checks too) to move on from.
const (
	typeString = "string"
	typeInt    = "int"
	typeLong   = "long"
	typeDouble = "double"
	typeObject = "object"
)

// maxRound is the most documents that one round of a scan fetches: the round that finds nothing to keep asks for twice
// as many, up to this.
// The operators that the filters name more than twice.
const (
	opType  = "$type"
	opEqual = "$eq"
	opCond  = "$cond"
)

const maxRound = 1000

// roundGrowth is the factor of the size of a round after a round that did not fill the page.
const roundGrowth = 2

// scanFilter is the filter of the last uses of a flag set that come after (afterAt, afterKey) in the order (last use,
// flag) and before the instant. The range on the last use is the bound of the index; the flag condition cuts the
// entries of the same second that the cursor has passed.
func (s *Store) scanFilter(flagSet string, before, afterAt int64, afterKey string) bson.D {
	return bson.D{
		{Key: mongoschema.PathSet, Value: flagSet},
		{Key: mongoschema.FieldAt, Value: bson.D{
			{
				Key:   opGte,
				Value: afterAt,
			},
			{Key: opLt, Value: before},
			{Key: opType, Value: bson.A{typeInt, typeLong, typeDouble}},
		}},
		{Key: opAnd, Value: bson.A{
			bson.D{{Key: mongoschema.PathFlag, Value: bson.D{{Key: opType, Value: typeString}}}},
			bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: mongoschema.FieldAt, Value: bson.D{{Key: opGreater, Value: afterAt}}}},
				bson.D{{Key: mongoschema.PathFlag, Value: bson.D{{Key: opGreater, Value: afterKey}}}},
			}}},
			bson.D{{Key: "$expr", Value: lastShape(flagSet)}},
			s.notExpired(),
		}},
	}
}

// lastShape is the expression that holds only for the documents of the exporter's shape: the _id is a document of
// exactly the fields of the key, in its order, with this flag set, and the use time is a number that a read takes: an
// integer, or a double that is whole and within 2^53 (any other has no place in the keyset). It is a residual filter:
// the bounds on the flag set and on the last use still drive the index. No document of another shape is returned, so
// none can share the position (last use, flag) of the valid one, the keyset of a page cannot step over a valid entry,
// and the _id is unique for the flag set and the flag.
// The $cond keeps the object conversion away from an _id that is not a document.
func lastShape(flagSet string) bson.D {
	key := mongoschema.LastKey("", "")
	pair := func(name string, value any) bson.D {
		return bson.D{{Key: "k", Value: name}, {Key: "v", Value: value}}
	}
	fields := bson.A{
		pair(key[0].Key, bson.D{{Key: "$literal", Value: flagSet}}),
		pair(key[1].Key, "$"+mongoschema.PathFlag),
	}
	exact := bson.D{{Key: opEqual, Value: bson.A{bson.D{{Key: "$objectToArray", Value: "$_id"}}, fields}}}
	// a number, and then: a double is whole and within 2^53 (the client reads no other), any other number is read as
	// it is. The type check comes first and in a $cond, so that an array, a text or a document is left out and never
	// reaches $trunc, which fails the whole query on them (the numeric bounds of the filter match the elements of an
	// array).
	ref := "$" + mongoschema.FieldAt
	readable := bson.D{{Key: opAnd, Value: bson.A{
		bson.D{{Key: opEqual, Value: bson.A{bson.D{{Key: "$trunc", Value: ref}}, ref}}},
		bson.D{{Key: opGte, Value: bson.A{ref, -float64(maxExactFloat)}}},
		bson.D{{Key: "$lte", Value: bson.A{ref, float64(maxExactFloat)}}},
	}}}
	number := bson.D{{Key: opCond, Value: bson.A{
		bson.D{{Key: opEqual, Value: bson.A{bson.D{{Key: opType, Value: ref}}, typeDouble}}}, readable, true,
	}}}
	whole := bson.D{{Key: opCond, Value: bson.A{bson.D{{Key: "$isNumber", Value: ref}}, number, false}}}

	return bson.D{{Key: opAnd, Value: bson.A{
		bson.D{{Key: opCond, Value: bson.A{
			bson.D{{Key: opEqual, Value: bson.A{bson.D{{Key: opType, Value: "$_id"}}, typeObject}}}, exact, false,
		}}},
		whole,
	}}}
}

// scanOptions orders by (last use, flag) with the simple collation, at most fetch documents.
func scanOptions(fetch int) *options.FindOptionsBuilder {
	return options.Find().
		SetProjection(projection(mongoschema.FieldAt)).
		SetSort(bson.D{{Key: mongoschema.FieldAt, Value: 1}, {Key: mongoschema.PathFlag, Value: 1}}).
		SetCollation(&options.Collation{Locale: collationSimple}).
		SetLimit(int64(fetch))
}

// Scan implements [store.Store]. The cursor names the last entry of the previous page by (last use, flag), and the
// next page is the keyset (last use, flag) > cursor, so a write between two pages moves no other entry; every page is
// one query on the index of (flag set, last use, flag).
func (s *Store) Scan(ctx context.Context, flagSet string, before time.Time, page store.Page) (store.KeyPage, error) {
	ctx, cancel := s.bound(ctx)
	defer cancel()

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

// collect reads limit+1 entries after the position. A document that the exporter could not have written is skipped, so
// when a round holds some it asks again from the position of the last document it read, and each round that did not
// fill the page asks for twice as many documents as the one before (up to maxRound): a long run of skipped documents
// costs a few queries and not one for each page entry. The context is checked before every round.
func (s *Store) collect(
	ctx context.Context, flagSet string, before int64, limit int, afterAt int64, afterKey string,
) ([]store.KeyLastUsed, error) {
	var entries []store.KeyLastUsed

	fetch := limit + 1

	for {
		err := ctx.Err()
		if err != nil {
			return nil, fmt.Errorf("scan rounds: %w", err)
		}

		read := 0

		err = s.run(ctx, s.last, s.scanFilter(flagSet, before, afterAt, afterKey), scanOptions(fetch),
			func(cursor *mongo.Cursor) error {
				found, readErr := readLast(cursor)
				if readErr != nil {
					return readErr
				}

				if !found.placed {
					return errShape
				}

				read++
				afterAt, afterKey = found.secs, found.flag

				if found.held {
					entries = append(entries, found.entry())
				}

				return nil
			})
		if err != nil {
			return nil, err
		}

		// enough entries is the answer; a query that gave fewer documents than it asked for means no more are left
		if len(entries) > limit || read < fetch {
			return entries, nil
		}

		fetch = max(limit+1-len(entries), min(fetch*roundGrowth, maxRound))
	}
}
