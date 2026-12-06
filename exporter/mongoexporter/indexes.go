package mongoexporter

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// The names of the indexes, as the user guide gives them to the operator.
const (
	indexBucketsKey = "s_r_b_f"
	indexBucketsTTL = "exp_ttl"
	indexLastKey    = "s_f"
	indexLastScan   = "s_at_f"
	indexLastTTL    = "exp_ttl"
)

// collation of the scan index: bytewise, whatever the default of the collection is.
const collationSimple = "simple"

// bucketIndexes are the indexes of the buckets collection: the unique key of a bucket of one flag, and the time to
// live on exp (a document expires when exp is reached).
func bucketIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys: bson.D{
				{Key: fieldSet, Value: 1},
				{Key: fieldRes, Value: 1},
				{Key: fieldStart, Value: 1},
				{Key: fieldFlag, Value: 1},
			},
			Options: options.Index().SetName(indexBucketsKey).SetUnique(true),
		},
		ttlIndex(indexBucketsTTL),
	}
}

// lastIndexes are the indexes of the last use collection: the unique key of a flag, the scan index that the read side
// pages by (use time, then flag), and the time to live on exp.
func lastIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: fieldSet, Value: 1}, {Key: fieldFlag, Value: 1}},
			Options: options.Index().SetName(indexLastKey).SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: fieldSet, Value: 1}, {Key: fieldAt, Value: 1}, {Key: fieldFlag, Value: 1}},
			Options: options.Index().SetName(indexLastScan).SetCollation(&options.Collation{Locale: collationSimple}),
		},
		ttlIndex(indexLastTTL),
	}
}

func ttlIndex(name string) mongo.IndexModel {
	return mongo.IndexModel{
		Keys:    bson.D{{Key: fieldExp, Value: 1}},
		Options: options.Index().SetName(name).SetExpireAfterSeconds(0),
	}
}
