// Package dynamodbexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to DynamoDB, as counters in time buckets and the last use of each flag, all in ONE table that
// the operator creates (the relay creates no table). The names, the keys and the bounds are those of package
// dynamoschema, which the read side shares. All times are UTC.
//
// The table has the partition key pk (S), the sort key sk (S), the time to live attribute exp (N, Unix seconds) and a
// global secondary index "last-index" on gpk (S) and gsk (S) that projects all attributes. An item of a counter is
// one flag in one bucket:
//
//	pk = u1#h#2026-12-09T14#<flag set>  (or u1#d#2026-12-09#<flag set> for a day), sk = <flag key>, n = count, exp
//
// and an item of a last use is the newest use of one flag:
//
//	pk = u1#last#<flag set>, sk = <flag key>, at = Unix seconds, exp, gpk = pk, gsk = <at, 20 digits>#<flag key>
//
// Only the last uses have gpk and gsk, so the index holds no counter, and its sort order is the order of (use time,
// flag key). In a flag set name the characters "#" and "%" are written as "%23" and "%25", so no flag set can make the
// key of another. THE KEY IS THE ITEM KEY: a count never depends on anything that the exporter keeps alive.
//
// One flush is one UpdateItem for each last use and each bucket of each flag, with at most [MaxInFlight] in flight
// (DynamoDB has no atomic add in a batch: BatchWriteItem only puts, and a transaction doubles the write cost). A
// counter is "SET exp = :exp ADD n :n", atomic on the server, so relays that write the same key lose nothing. A last
// use is set only when "attribute_not_exists(at) OR at <= :at": its attributes, the ones of the index too, move
// together in that one update, the use time never moves back, and the failed condition (a newer use is stored) is the
// expected answer and no error. With a last-use retention of zero the update removes exp, so the item never expires.
// The table must have its time to live set on exp; DynamoDB deletes lazily, up to 48 hours late, so the read side
// checks exp.
//
// The flush is bounded by Timeout, all calls together. An item that failed for a reason that may pass (throttling, a
// network error, a deadline) is sent again ONCE within the flush, alone: an item that was applied is never sent again
// by the flush. An item that DynamoDB refuses for good (ValidationException: a key over its size limit, an item over
// 400 KB, a number that would overflow) is DROPPED: counted, and logged on each state change with the count and the
// error code, never a key; the flush succeeds for the rest. A flush in which EVERY item was refused for good fails with
// the code, so that a bad table shows as a failing exporter and not as usage that is thrown away. A table that does not
// exist fails the flush with [ErrMissingTable] at once. A flag key that is empty, over 1,003 bytes (so that the sort
// key of the index fits 1,024) or not valid UTF-8, and a flag set that is over 1,024 bytes, not valid UTF-8 or whose
// escaped key is over 2,048 bytes, is left out up front, counted in one log line on each state change. (An empty flag
// set name is held: its key has the prefix.) An item cannot reach 400 KB with these bounds.
//
// Counts are AT LEAST ONCE. ADD is not idempotent and DynamoDB offers no cheap token for a plain UpdateItem (a
// transaction with a client request token covers ten minutes, but doubles the write cost). When a flush fails as a
// whole (an item still failed after its repeat, the deadline came, the table is missing), its manager sends it again
// with all its records, so the counts of the items that were APPLIED in the failed flush are added again. An item whose
// answer was lost (a network error or a deadline after the service applied it) is counted again by its repeat. A last
// use is idempotent. A flush that succeeds counts each item once, unless an answer was lost as said.
//
// Errors hold no endpoint, table, key, credential or flag text: an endpoint that cannot be reached or a connection
// that broke is [store.ErrUnavailable], an answer of the service is [store.ErrReplied] followed by its error code (for
// example ProvisionedThroughputExceededException) and nothing else, and the end of the context passes through. The
// client belongs to the connection factory: the exporter has nothing to close, and the relay does not wait for the
// endpoint when it starts.
package dynamodbexporter
