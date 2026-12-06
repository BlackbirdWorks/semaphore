package mongostore

import (
	"go.mongodb.org/mongo-driver/v2/bson"
)

// keyID is the _id of a bucket: the ordered key that the exporter writes. A field that is missing or of another type
// leaves its pointer nil and the document is refused.
type keyID struct {
	S *string `bson:"s"`
	R *string `bson:"r"`
	B *int64  `bson:"b"`
	F *string `bson:"f"`
}

// bucketDoc is a document of the buckets collection.
type bucketDoc struct {
	ID keyID  `bson:"_id"`
	N  *int64 `bson:"n"`
}

// lastID is the _id of a last use.
type lastID struct {
	S *string `bson:"s"`
	F *string `bson:"f"`
}

// lastDoc is a document of the last use collection.
type lastDoc struct {
	ID lastID `bson:"_id"`
	At *int64 `bson:"at"`
}

// projection keeps the fields that are read: the _id comes with it.
func projection(field string) bson.D { return bson.D{{Key: field, Value: 1}} }
