package mongostore

import (
	"errors"
	"fmt"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/internal/usagekit/mongoschema"
)

// fieldN is the count of a bucket.
const fieldN = "n"

// A document that the exporter could not have written is skipped by every read, with no error: a count or use time
// of another type (it is a 32-bit or 64-bit integer, or a double that is finite, whole and within 2^53; a double that
// is not whole, NaN, infinite or larger is skipped), a negative count or use time, an _id that is not the exporter's
// key (not a document, other fields, or the same fields in another order, which MongoDB takes for another key), a name
// that is not stored. One stray document must not make the usage unreadable. A document that is not in the range, or
// is expired, is left out by the query.

// errShape is the reason of a document that a scan cannot move past. The query leaves out every document without a
// use time that a read takes (skipping one in the client could not move the position past it, and the entries behind it
// would be hidden), so this is a defence against a reply that does not hold the filter; it never reaches the caller.
var errShape = errors.New("document shape")

// projection keeps the fields that are read: the _id comes with it.
func projection(field string) bson.D { return bson.D{{Key: field, Value: 1}} }

// decodeDoc reads the cursor's document as ordered fields.
func decodeDoc(cursor *mongo.Cursor) (bson.D, error) {
	var doc bson.D

	err := cursor.Decode(&doc)
	if err != nil {
		return nil, fmt.Errorf("decode document: %w", err)
	}

	return doc, nil
}

// field is the value of the named field of an ordered document, nil when it has none.
func field(doc bson.D, name string) any {
	for _, entry := range doc {
		if entry.Key == name {
			return entry.Value
		}
	}

	return nil
}

// stringField is the value of a field that is a string.
func stringField(doc bson.D, name string) (string, bool) {
	value := field(doc, name)
	text, ok := value.(string)

	return text, ok
}

// maxExactFloat is the largest number below which every whole number is a double of its own (2^53): a double that is
// larger cannot be told from its neighbours, so it is no count and no time.
const maxExactFloat = 1 << 53

// int64Field is the value of a field that holds a whole number: a 64-bit or 32-bit integer, or a double that is finite,
// whole and within 2^53 (a bucket that another tool made with a double stays a double under the exporter's $inc, and
// is a count all the same). Any other double, and any other type, is not read.
func int64Field(doc bson.D, name string) (int64, bool) {
	value := field(doc, name)

	switch number := value.(type) {
	case int64:
		return number, true
	case int32:
		return int64(number), true
	case float64:
		if math.IsNaN(number) || math.Abs(number) > maxExactFloat || number != math.Trunc(number) {
			return 0, false
		}

		return int64(number), true
	default:
		return 0, false
	}
}

// keyOf is the _id of the document when it is a document with the fields of the key, in the order of the key, and
// false for anything else.
func keyOf(doc, want bson.D) (bson.D, bool) {
	value := field(doc, "_id")

	key, ok := value.(bson.D)
	if !ok || len(key) != len(want) {
		return nil, false
	}

	for i := range key {
		if key[i].Key != want[i].Key {
			return nil, false
		}
	}

	return key, true
}

// bucketRead is a document of the buckets collection of the shape of the exporter's.
type bucketRead struct {
	flag  string
	res   string
	start int64
	n     int64
}

// readBucket decodes a document of the buckets collection; it is false for a document that is not the exporter's.
func readBucket(cursor *mongo.Cursor) (bucketRead, bool, error) {
	doc, err := decodeDoc(cursor)
	if err != nil {
		return bucketRead{}, false, err
	}

	key, ok := keyOf(doc, mongoschema.BucketKey("", "", 0, ""))
	if !ok {
		return bucketRead{}, false, nil
	}

	_, setOK := stringField(key, "s")
	res, resOK := stringField(key, "r")
	start, startOK := int64Field(key, "b")
	flag, flagOK := stringField(key, "f")
	n, nOK := int64Field(doc, fieldN)

	return bucketRead{flag: flag, res: res, start: start, n: n},
		setOK && resOK && startOK && flagOK && nOK && n >= 0 && mongoschema.Holdable(flag), nil
}

// lastRead is a document of the last use collection: the flag and its use time in unix seconds. held is false for a
// document that the exporter could not have written; the flag and the time are still those of the document when the
// query has made sure of their types, which is what a scan needs to move on past it.
type lastRead struct {
	flag string
	secs int64
	held bool
	// placed is false when the document has no flag name or use time of the right type
	placed bool
}

// readLast decodes a document of the last use collection.
func readLast(cursor *mongo.Cursor) (lastRead, error) {
	doc, err := decodeDoc(cursor)
	if err != nil {
		return lastRead{}, err
	}

	value := field(doc, "_id")
	id, isDoc := value.(bson.D)
	flag, flagOK := stringField(id, "f")
	secs, atOK := int64Field(doc, mongoschema.FieldAt)

	if !isDoc || !flagOK || !atOK {
		return lastRead{}, nil
	}

	_, keyOK := keyOf(doc, mongoschema.LastKey("", ""))
	_, setOK := stringField(id, "s")

	return lastRead{
		flag:   flag,
		secs:   secs,
		placed: true,
		held:   keyOK && setOK && secs >= 0 && mongoschema.Holdable(flag),
	}, nil
}
