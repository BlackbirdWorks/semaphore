package mongoexporter

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// The names of the indexes, as the user guide gives them to the operator.
const (
	indexBucketsRead = "read"
	indexBucketsTTL  = "exp_ttl"
	indexLastScan    = "scan"
	indexLastTTL     = "exp_ttl"
)

// The roles of the helper indexes, as the log names them (never a collection or an index name).
const (
	roleBucketsRead = "buckets-read"
	roleBucketsTTL  = "buckets-expiry"
	roleLastScan    = "last-scan"
	roleLastTTL     = "last-expiry"
)

// collationSimple is the collation of the scan index: bytewise, whatever the default of the collection is.
const collationSimple = "simple"

// helper is one index of the exporter. None of them is needed for a count to be right: the key of a document is its
// _id, which MongoDB always indexes and keeps unique. A missing helper costs the operator one thing (see each).
type helper struct {
	model mongo.IndexModel
	// role names the index in the log.
	role string
	// last tells the collection: the last use collection when true, the buckets collection when false.
	last bool
}

// helpers are the indexes the exporter creates, each with its own command so that a conflict with an index of the
// operator on one of them cannot keep the others from being made.
//
//   - buckets-read serves the read side (set, resolution, flag, bucket start): without it reads scan the collection.
//   - buckets-expiry removes expired buckets: without it they stay for ever.
//   - last-scan serves the scan of last uses by (use time, flag) within a flag set: without it that scan is slow.
//   - last-expiry removes expired last uses: without it they stay for ever.
func helpers() []helper {
	return []helper{
		{
			role: roleBucketsRead,
			model: mongo.IndexModel{
				Keys: bson.D{
					{Key: pathSet, Value: 1}, {Key: pathRes, Value: 1}, {Key: pathFlag, Value: 1},
					{Key: pathStart, Value: 1},
				},
				Options: options.Index().SetName(indexBucketsRead),
			},
		},
		{role: roleBucketsTTL, model: ttlIndex(indexBucketsTTL)},
		{
			role: roleLastScan,
			last: true,
			model: mongo.IndexModel{
				Keys: bson.D{{Key: pathSet, Value: 1}, {Key: fieldAt, Value: 1}, {Key: pathFlag, Value: 1}},
				Options: options.Index().
					SetName(indexLastScan).
					SetCollation(&options.Collation{Locale: collationSimple}),
			},
		},
		{role: roleLastTTL, last: true, model: ttlIndex(indexLastTTL)},
	}
}

func ttlIndex(name string) mongo.IndexModel {
	return mongo.IndexModel{
		Keys:    bson.D{{Key: fieldExp, Value: 1}},
		Options: options.Index().SetName(name).SetExpireAfterSeconds(0),
	}
}
