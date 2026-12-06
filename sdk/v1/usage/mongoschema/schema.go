package mongoschema

import (
	"fmt"
	"regexp"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// The fields of the documents: the key fields are inside the _id, the others are at the top.
const (
	FieldAt  = "at"
	FieldExp = "exp"
	FieldN   = "n"
)

// The paths of the key fields, as the indexes and the reads name them.
const (
	PathSet   = "_id.s"
	PathRes   = "_id.r"
	PathStart = "_id.b"
	PathFlag  = "_id.f"
)

// MaxNameBytes is the longest flag key or flag set name that is stored. Longer names are left out, like the ones BSON
// cannot hold.
const MaxNameBytes = 1024

// The r field of a bucket: the width of its time span.
const (
	ResHour = "h"
	ResDay  = "d"
)

// The suffixes of the two collections, after the prefix.
const (
	BucketsSuffix = "_buckets"
	LastSuffix    = "_last"
)

// DefaultPrefix is the key prefix that an empty one stands for.
const DefaultPrefix = "semaphore_usage"

// The bounds of a namespace (database, a dot and collection) that MongoDB accepts.
const (
	maxDatabase  = 63
	maxNamespace = 255
)

// MaxPrefix is the longest key prefix: the longer suffix and the longest database name still make a namespace that
// MongoDB accepts.
const MaxPrefix = maxNamespace - maxDatabase - 1 - len(BucketsSuffix)

// ErrInvalidPrefix is returned for a key prefix that is not 1 to [MaxPrefix] characters of [A-Za-z0-9_].
var ErrInvalidPrefix = fmt.Errorf(
	"the key prefix is not 1 to %d characters of A-Z, a-z, 0-9 and _", MaxPrefix)

var prefixRE = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// Collections are the names of the two collections of a key prefix.
type Collections struct {
	Buckets, Last string
}

// CollectionsOf checks the prefix ([DefaultPrefix] for an empty one) and names the two collections.
func CollectionsOf(prefix string) (Collections, error) {
	if prefix == "" {
		prefix = DefaultPrefix
	}

	if len(prefix) > MaxPrefix || !prefixRE.MatchString(prefix) {
		return Collections{}, ErrInvalidPrefix
	}

	return Collections{Buckets: prefix + BucketsSuffix, Last: prefix + LastSuffix}, nil
}

// BucketKey is the _id of a bucket document. The order of its fields is part of the key (MongoDB compares embedded
// documents field by field, in order), so it is an ordered document and not a struct (the field alignment of a struct
// would reorder it) and never a map.
func BucketKey(flagSet, res string, start int64, flag string) bson.D {
	return bson.D{
		{Key: "s", Value: flagSet}, {Key: "r", Value: res}, {Key: "b", Value: start}, {Key: "f", Value: flag},
	}
}

// LastKey is the _id of a last use document (fixed field order, like [BucketKey]).
func LastKey(flagSet, flag string) bson.D {
	return bson.D{{Key: "s", Value: flagSet}, {Key: "f", Value: flag}}
}

// Holdable reports whether a BSON string can hold the name: valid UTF-8 and at most [MaxNameBytes] bytes. The exporter
// leaves any other name out, so none is ever stored.
func Holdable(name string) bool { return len(name) <= MaxNameBytes && utf8.ValidString(name) }
