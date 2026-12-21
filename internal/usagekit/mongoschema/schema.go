package mongoschema

import (
	"regexp"
	"unicode/utf8"
)

// The fields of the documents: the key fields are inside the _id, the others are at the top.
const (
	FieldAt  = "at"
	FieldExp = "exp"
)

// The names of the key fields inside the _id.
const (
	KeySet   = "s"
	KeyRes   = "r"
	KeyStart = "b"
	KeyFlag  = "f"
)

// The paths of the key fields, as the indexes and the reads name them.
const (
	PathSet   = "_id." + KeySet
	PathRes   = "_id." + KeyRes
	PathStart = "_id." + KeyStart
	PathFlag  = "_id." + KeyFlag
)

// maxNameBytes is the longest flag key or flag set name that is stored. Longer names are left out, like the ones BSON
// cannot hold.
const maxNameBytes = 1024

// The r field of a bucket: the width of its time span.
const (
	ResHour = "h"
	ResDay  = "d"
)

// The suffixes of the two collections, after the prefix.
const (
	bucketsSuffix = "_buckets"
	lastSuffix    = "_last"
)

// DefaultPrefix is the key prefix that an empty one stands for.
const DefaultPrefix = "semaphore_usage"

// The bounds of a namespace (database, a dot and collection) that MongoDB accepts.
const (
	maxDatabase  = 63
	maxNamespace = 255
)

// maxPrefix is the longest key prefix: the longer suffix and the longest database name still make a namespace that
// MongoDB accepts. The exporter states the same number as its MaxKeyPrefix, and a test of the exporter pins that the
// reader and the writer take the same prefixes.
const maxPrefix = maxNamespace - maxDatabase - 1 - len(bucketsSuffix)

var prefixRE = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// Collections are the names of the two collections of a key prefix.
type Collections struct {
	Buckets, Last string
}

// CollectionsOf checks the prefix ([DefaultPrefix] for an empty one) and names the two collections; it is false for a
// prefix that is not 1 to 183 characters of [A-Za-z0-9_].
func CollectionsOf(prefix string) (Collections, bool) {
	if prefix == "" {
		prefix = DefaultPrefix
	}

	if len(prefix) > maxPrefix || !prefixRE.MatchString(prefix) {
		return Collections{}, false
	}

	return Collections{Buckets: prefix + bucketsSuffix, Last: prefix + lastSuffix}, true
}

// BucketKeyFields are the names of the fields of the _id of a bucket document, in order. The order is part of the key
// (MongoDB compares embedded documents field by field, in order), so the writer builds the _id as an ordered document
// (never a struct, whose field alignment would reorder it, and never a map) with these names, and the reader checks a
// document against them.
func BucketKeyFields() []string { return []string{KeySet, KeyRes, KeyStart, KeyFlag} }

// LastKeyFields are the names of the fields of the _id of a last use document, in order (like [BucketKeyFields]).
func LastKeyFields() []string { return []string{KeySet, KeyFlag} }

// Holdable reports whether a BSON string can hold the name: valid UTF-8 and at most 1,024 bytes. The exporter
// leaves any other name out, so none is ever stored.
func Holdable(name string) bool { return len(name) <= maxNameBytes && utf8.ValidString(name) }
