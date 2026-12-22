package store

import (
	"time"
)

// RollUpOptions say what one call of the RollUp method of the roller of package dynamodbrollup folds.
type RollUpOptions struct {
	// From and Until are the window of the buckets that are folded: a bucket is in it when it starts at or after From
	// and before Until (Until zero means now). From is required: it is what keeps the call from looking at every
	// bucket there ever was.
	From, Until time.Time
	// FlagSets are the flag sets to fold (required: nothing here lists the flag sets of a table).
	FlagSets []string
	// Kinds are the bucket kinds, [Hour] and [Day]; empty means both.
	Kinds []Granularity
	// Force folds each bucket of the window as the pass that is due says, whatever its marker says (even one that is
	// confirmed): the remedy for a replication outage longer than an hour (the confirm delay).
	Force bool
}

// RollUpReport is what one call of the RollUp method of the roller of package dynamodbrollup did.
type RollUpReport struct {
	// BucketsFolded is the number of buckets that got a marker (or a new one); BucketsFinal how many of them got the
	// final one; BucketsDone those that were final already and cost one read; BucketsWaiting those in the window that
	// are too young for a first pass.
	BucketsFolded, BucketsFinal, BucketsDone, BucketsWaiting int
	// ShardsFolded is the number of shards whose aggregates were written, ShardsSkipped those that needed nothing
	// (the same packed items as the last fold saw, or no counts at all).
	ShardsFolded, ShardsSkipped int
	// ItemsWritten is the number of items written (shard aggregates and markers).
	ItemsWritten int
	// Reads is the number of reads: one for each marker read, each Query of a partition (whatever its pages) and each
	// BatchGetItem of the marker, Writes the number of BatchWriteItem calls that were sent (a failed one included).
	Reads, Writes int
}

// Marker is what the passes of the roll-up left on a bucket: Found says that some pass folded it, Pass is the number
// of the last pass that did (1 first, 2 second, 3 final, 4 confirm), Final that the final pass ran
// and Confirmed that the confirm pass did (nothing folds the bucket after it). It is the bookkeeping of the relays that
// run the roll-up, and no read of counts uses it: a reader trusts one shard aggregate at a time. At is when the marker
// was written.
type Marker struct {
	At        time.Time
	Pass      int64
	Found     bool
	Final     bool
	Confirmed bool
	// Unread is true when the read of this marker failed (the answer says nothing about the bucket): the other
	// markers of the same call are right. It is set only together with the error of the Markers and PeekMarkers methods
	// of the roller of package dynamodbrollup.
	Unread bool
}

// BucketRef names one bucket: its flag set, its kind and its start.
type BucketRef struct {
	Start   time.Time
	FlagSet string
	Kind    Granularity
}
