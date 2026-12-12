package dynamoitems

import (
	"time"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// PartitionOf is the partition key of the counters of the writers in one shard of the bucket that starts at start, and
// LegacyOf the one of the counters that all writers shared (earlier versions: still read, never written).
func PartitionOf(res store.Granularity, flagSet string, start time.Time, shard string) string {
	if res == store.Day {
		return dynamoschema.DayPK(flagSet, start, shard)
	}

	return dynamoschema.HourPK(flagSet, start, shard)
}

// LegacyOf is the partition key of the shared counters of earlier versions.
func LegacyOf(res store.Granularity, flagSet string, start time.Time) string {
	if res == store.Day {
		return dynamoschema.LegacyDayPK(flagSet, start)
	}

	return dynamoschema.LegacyHourPK(flagSet, start)
}

// KeyOf is the key of the item at the partition and the sort key.
func KeyOf(partition, sort string) Item {
	return Item{dynamoschema.AttrPK: StrAttr(partition), dynamoschema.AttrSK: StrAttr(sort)}
}
