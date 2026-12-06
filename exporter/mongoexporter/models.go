package mongoexporter

import (
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// The fields of the documents: the key fields are inside the _id, the others are at the top.
const (
	fieldAt  = "at"
	fieldExp = "exp"
)

// The paths of the key fields, as the indexes and the read side name them.
const (
	pathSet   = "_id.s"
	pathRes   = "_id.r"
	pathStart = "_id.b"
	pathFlag  = "_id.f"
)

// maxNameBytes is the longest flag key or flag set name that is stored (the same bound as the PostgreSQL exporter).
// Longer names are left out, like the ones BSON cannot hold, and counted.
const maxNameBytes = 1024

// The suffixes of the two collections, after the prefix.
const (
	bucketsSuffix = "_buckets"
	lastSuffix    = "_last"
)

// The r field of a bucket: the width of its time span.
const (
	resHour = "h"
	resDay  = "d"
)

// DefaultKeyPrefix is the key prefix of an entry that sets none.
const DefaultKeyPrefix = "semaphore_usage"

// MaxKeyPrefix is the longest key prefix: the longer suffix and the longest database name still make a namespace
// that MongoDB accepts.
const MaxKeyPrefix = storekit.MaxMongoNamespace - storekit.MaxMongoDatabase - 1 - len(bucketsSuffix)

// ErrInvalidKeyPrefix is returned for a key prefix that is not 1 to [MaxKeyPrefix] characters of [A-Za-z0-9_].
var ErrInvalidKeyPrefix = fmt.Errorf(
	"mongoexporter: the key prefix is not 1 to %d characters of A-Z, a-z, 0-9 and _", MaxKeyPrefix)

var prefixRE = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// collections are the names of the two collections.
type collections struct {
	buckets, last string
}

// collectionsOf checks the prefix (the default for an empty one) and names the two collections.
func collectionsOf(prefix string) (collections, error) {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}

	if len(prefix) > MaxKeyPrefix || !prefixRE.MatchString(prefix) {
		return collections{}, ErrInvalidKeyPrefix
	}

	return collections{buckets: prefix + bucketsSuffix, last: prefix + lastSuffix}, nil
}

// CheckKeyPrefix reports whether prefix (the default for an empty one) makes valid collection names. The error is
// [ErrInvalidKeyPrefix].
func CheckKeyPrefix(prefix string) error {
	_, err := collectionsOf(prefix)

	return err
}

// bucketKey is the _id of a bucket document. The order of its fields is part of the key (MongoDB compares embedded
// documents field by field, in order), so it is an ordered document and not a struct (the field alignment of a struct
// would reorder it) and never a map.
func bucketKey(flagSet, res string, start int64, flag string) bson.D {
	return bson.D{
		{Key: "s", Value: flagSet}, {Key: "r", Value: res}, {Key: "b", Value: start}, {Key: "f", Value: flag},
	}
}

// lastKey is the _id of a last use document (fixed field order, like [bucketKey]).
func lastKey(flagSet, flag string) bson.D {
	return bson.D{{Key: "s", Value: flagSet}, {Key: "f", Value: flag}}
}

// idFilter is the filter of an upsert: the _id alone.
func idFilter(id bson.D) bson.D {
	return bson.D{{Key: "_id", Value: id}}
}

// count is the $inc of a bucket.
type count struct {
	N int64 `bson:"n"`
}

// expiry is the $max of a bucket: the later expiry wins.
type expiry struct {
	Exp time.Time `bson:"exp"`
}

// lastUse is the $max of a last use: the use time never moves back, and neither does the expiry. A nil expiry is
// "never" and is not part of the update.
type lastUse struct {
	Exp *time.Time `bson:"exp,omitempty"`
	At  int64      `bson:"at"`
}

// noExpiry is the $unset of a last use that never expires: the field goes, so that the time to live index leaves the
// document alone.
type noExpiry struct {
	Exp string `bson:"exp"`
}

// models are the write models of one flush, one slice for each collection.
type models struct {
	buckets, last []mongo.WriteModel
}

// modelsOf builds the upserts of one flush. The order is fixed (flag sets, then resolution, then bucket start, then
// flag, in bytewise order), so that two flushes of the same keys issue the same operations. A flag whose flag set or
// key BSON cannot hold (see [holdable]) is left out and counted in skipped.
func modelsOf(batch usagefold.Batch) (models, int) {
	var (
		out     models
		skipped int
	)

	for _, name := range batch.SetNames() {
		set := batch.Sets[name]

		if !holdable(name) {
			skipped += len(set.FlagKeys())

			continue
		}

		var expires *time.Time
		if !set.LastExpireAt.IsZero() {
			expires = new(set.LastExpireAt.UTC())
		}

		out.addBuckets(name, resHour, set.Hours)
		out.addBuckets(name, resDay, set.Days)

		for _, flag := range set.FlagKeys() {
			if !holdable(flag) {
				skipped++

				continue
			}

			out.last = append(out.last, lastModel(name, flag, set.Last[flag], expires))
		}
	}

	return out, skipped
}

// addBuckets appends the upserts of the buckets of one flag set and resolution, oldest bucket first, flags in bytewise
// order. A flag that cannot be held is left out; [modelsOf] counts it once, by its last use.
func (m *models) addBuckets(flagSet, res string, held []usagefold.Bucket) {
	for _, bucket := range held {
		for _, flag := range bucket.FlagKeys() {
			if !holdable(flag) {
				continue
			}

			m.buckets = append(m.buckets, mongo.NewUpdateOneModel().
				SetFilter(idFilter(bucketKey(flagSet, res, bucket.Start.Unix(), flag))).
				SetUpdate(bson.D{
					{Key: "$inc", Value: count{N: bucket.Counts[flag]}},
					{Key: "$max", Value: expiry{Exp: bucket.ExpireAt.UTC()}},
				}).
				SetUpsert(true))
		}
	}
}

func lastModel(flagSet, flag string, used int64, expires *time.Time) *mongo.UpdateOneModel {
	update := bson.D{{Key: "$max", Value: lastUse{At: used, Exp: expires}}}
	if expires == nil {
		update = append(update, bson.E{Key: "$unset", Value: noExpiry{}})
	}

	return mongo.NewUpdateOneModel().
		SetFilter(idFilter(lastKey(flagSet, flag))).
		SetUpdate(update).
		SetUpsert(true)
}

// holdable reports whether a BSON string can hold the name: valid UTF-8 and at most [maxNameBytes] bytes, as the BSON
// specification says. MongoDB 9 accepts other bytes through the driver (the docker test probes it), but a server or a
// reader that checks the text would refuse the whole bulk write of the flush, again at every flush: the flag is left
// out, and counted. A NUL byte is legal in the value of a BSON string (the string has a length), and a dot or a dollar
// sign is no problem for a value.
func holdable(name string) bool { return len(name) <= maxNameBytes && utf8.ValidString(name) }
