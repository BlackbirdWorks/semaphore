// Package dynamodbexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to DynamoDB, as counters in time buckets and the last use of each flag, all in ONE table that
// the operator creates (the relay creates no table). The names, the keys and the bounds are those of package
// dynamoschema, which the read side shares. All times are UTC.
//
// The table has the partition key pk (S), the sort key sk (S), the time to live attribute exp (N, Unix seconds) and a
// global secondary index "last-index" on gpk (S) and gsk (S) that projects all attributes. An item of a counter is
// the total of ONE writer for one flag in one bucket:
//
//	pk = u2#h#2026-12-09T14#<flag set>  (or u2#d#2026-12-09#<flag set> for a day), sk = <flag key>#<writer>, n, exp, f
//
// where the writer is 32 lowercase hex characters: 24 random ones that each Exporter makes when it first exports (a
// relay instance), and 8 of generation (see "Late records"). The reader sums the items of all writers (and the items
// of the earlier layout, "u1#...", which had one item for all relays). An item of a last use is the newest use of one
// flag:
//
//	pk = u1#last#<flag set>, sk = <flag key>, at = Unix seconds, exp, gpk = pk, gsk = <at, 20 digits>#<flag key>
//
// Only the last uses have gpk and gsk, so the index holds no counter, and its sort order is the order of (use time,
// flag key). In a flag set name the characters "#" and "%" are written as "%23" and "%25", so no flag set can make the
// key of another. THE KEY IS THE ITEM KEY: a count never depends on anything that the exporter keeps alive.
//
// One flush is one UpdateItem for each last use and each bucket of each flag, with at most 16 in flight
// (DynamoDB has no atomic add in a batch: BatchWriteItem only puts, and a transaction doubles the write cost).
//
// WHY ONE ITEM FOR EACH WRITER: on a DynamoDB global table each replica takes writes and a conflict keeps the later
// write of the WHOLE item. Two relays that add to one shared item through two replicas then lose counts. Here an item
// has one writer, and the writer sets it to its running total ("SET n = :total"), never adds: the later write of one
// writer is the larger total whichever replica takes it, a repeat of a write changes nothing, and the sum over the
// writers is exact once the replication is done. The relay keeps its totals in memory (one number for each flag in
// each open bucket: bounded by the flags, not by the evaluations); a bucket that is past its end plus one hour is
// forgotten. A restarted relay is a new writer: the old total stays and is summed.
//
// The condition of a counter lets the write through when no total is stored, when the stored total is not above what
// this writer has counted (it is lower only while a replica lags), or when it is the earlier attempt of the same
// delivery and not above the new total. The delivery is named by its first record ("f"): the manager keeps the
// records in order and sends the ones of a failed flush again at the head of the next batch, so the repeat starts with
// the same record, and a flush after the manager dropped records starts with another one.
//
// A flush that fails after some writes landed is therefore safe in all of these cases: the repeat writes the absolute
// totals (the keys that landed are written again with the same or a larger total, the others for the first time); if
// the manager DROPS the records instead, the next flush finds a stored total that this writer did not count, the
// refusal returns the item (ReturnValuesOnConditionCheckFailure ALL_OLD, no extra request), the writer takes the stored
// total as counted and writes stored plus the new count. Nothing that landed is lost and a repeat counts nothing twice.
// The memory total changes only when the whole flush succeeded (or when a stored total is taken as counted).
//
// Late records: a record of a bucket that is past its end plus one hour is no longer in the memory of the writer. It is
// written as a fresh item under the writer key of the next generation (8 hex characters of a counter that moves when a
// flush with late records succeeded) with the count of that flush alone, so that it is added to the sum and nothing
// of it is held.
//
// A last use is set only when "attribute_not_exists(at) OR at <= :at": its attributes, the ones of the index too,
// move together in that one update, the use time never moves back, and the failed condition (a newer use is stored)
// is the expected answer and no error. The last-use item stays shared by all relays: on a global table the later write
// wins, not the larger time, so the use time of a flag can be off by one flush interval plus the replication lag.
// With a last-use retention of zero the update removes exp, so the item never expires. The table must have its time to
// live set on exp; DynamoDB deletes lazily, up to 48 hours late, so the read side checks exp.
//
// The flush is bounded by Timeout, all calls together. An item that failed for a reason that may pass (throttling, a
// network error, a deadline) is sent again ONCE within the flush, alone: an item whose answer was an error is sent
// again, an item that was answered with success is not. An item that DynamoDB refuses for good, for THAT item
// (ValidationException: a key over its size limit, an item over 400 KB, a number that would overflow; and
// ItemCollectionSizeLimitExceededException), is DROPPED: counted, and logged on each state change of a flush that
// completed, with the count and the error code, never a key; the flush succeeds for the rest. A flush in which EVERY
// item was refused for good fails with the code, so that a bad table shows as a failing exporter and not as usage that
// is thrown away. Any other answer is retried once and then fails the flush, among them the answers that mean a fault
// of the configuration (AccessDeniedException, UnrecognizedClientException) and codes this package does not know. A
// table that does not exist fails the flush with [ErrMissingTable] at once, and the calls that were not sent yet are
// not sent. A flag key that is empty, over 991 bytes (so that the sort key of a counter, with the writer, fits 1,024)
// or not valid UTF-8, and a flag set that is over 1,024 bytes, not valid UTF-8 or whose escaped key is over 2,048 bytes, is left
// out up front, counted in one log line on each state change. (An empty flag set name is held: its key has the
// prefix.) An item cannot reach 400 KB with these bounds.
//
// Counts are exact in these cases: the answer of an item is lost (the service applied it) and the item is sent again, in
// the flush or by the manager; the SDK client repeats a call by itself; a flush that fails as a whole is sent again, or
// its records are dropped. They can be off in two edge cases: the manager drops only the FRONT of the records of a
// failed flush and sends the rest again (the records that stay and had landed are counted twice, at most one batch),
// and a failed flush whose writes landed on one replica is followed by a drop while the next write goes to another
// replica that does not hold them yet (those writes are overwritten when the replicas meet).
//
// The newest write sets the retention: "exp" is the flush time plus the retention of the
// writer that wrote last, for a counter (a fixed bucket end plus the retention) and for a last use whose "at" is not
// older, so relays that share a table must agree on their retentions and their clocks.
//
// Errors hold no endpoint, table, key, credential or flag text: an endpoint that cannot be reached or a connection
// that broke is [store.ErrUnavailable], an answer of the service is [store.ErrReplied] followed by its error code (for
// example ProvisionedThroughputExceededException) and nothing else, and the end of the context passes through. The
// client belongs to the connection factory: the exporter has nothing to close, and the relay does not wait for the
// endpoint when it starts.
package dynamodbexporter
