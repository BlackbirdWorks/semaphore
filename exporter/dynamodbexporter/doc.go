// Package dynamodbexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to DynamoDB, as counters in time buckets and the last use of each flag, all in ONE table that
// the operator creates (the relay creates no table). The names, the keys and the bounds are those of package
// dynamoschema, which the read side shares. All times are UTC.
//
// The table has the partition key pk (S), the sort key sk (S), the time to live attribute exp (N, Unix seconds) and a
// global secondary index "last-index" on gpk (S) and gsk (S) that projects all attributes. An item of a counter is
// the total of ONE writer for one flag in one bucket:
//
//	pk = u2#h#2026-12-09T14#<flag set>  (or u2#d#2026-12-09#<flag set> for a day), sk = <flag key>#<writer>, n, exp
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
// HOW THE COUNTS ARE KEPT: the exporter owns them. Export first takes EVERY record of the batch into the running totals
// of this writer (one number for each flag in each bucket of each flag set), marks those keys dirty, and then writes
// the absolute total of every dirty key with one UpdateItem each (at most 16 in flight; DynamoDB has no atomic add in a
// batch: BatchWriteItem only puts, and a transaction doubles the write cost). A key whose write was taken, or refused
// by the condition, is clean. A key whose write failed STAYS dirty and is written again by the next Export with the
// total it has then. Export returns nil once the batch is counted, also when writes failed: the manager must never send
// the records again, they are in the totals already. It returns an error only for a record it cannot count
// ([usagefold.ErrUnsupportedEvent], [usagefold.ErrBadRecord]), a bad table name, no client, and a flush in which every
// item was refused for good. The failures are logged once for each flush, with counts and a class, never a key, and
// [Exporter.Stats] shows them (dirty keys, failed and taken writes, totals dropped).
//
// WHY ONE ITEM FOR EACH WRITER: on a DynamoDB global table each replica takes writes and a conflict keeps the later
// write of the WHOLE item. Two relays that add to one shared item through two replicas then lose counts. Here an item
// has one writer, and the writer sets it to its running total ("SET n = :total"), never adds: the later write of one
// writer is the larger total whichever replica takes it, a repeat of a write changes nothing, and the sum over the
// writers is exact once the replication is done. A restarted relay is a new writer: the old total stays and is summed.
//
// The condition of a counter is "attribute_not_exists(n) OR n <= :total". A refusal means that a larger total of this
// same writer is stored (a request that arrived late; the writer id is random for each process and never reused), so
// it is a success. A damaged item (n not a number) is refused too and cannot be told apart from it without reading the
// item: it counts as written; the exporter never reads.
//
// A closed bucket (its end plus one hour) is SEALED: before a clean key of it is forgotten its total is written once
// more. That heals a delayed older request that reached another replica later and overwrote a larger total by
// last-writer-wins (or a replica with a clock that is behind). A seal that fails keeps the key, dirty. A dirty key is
// never forgotten, except by the age cap: a total that stayed unwritten for more than 24 hours after its bucket closed
// is dropped, logged with the count, and counted in [Stats.Aged], so that a store that stays down does not grow the
// memory for ever (about 100 bytes for each flag and bucket).
//
// Late records: a record of a bucket that is past its end plus one hour and has no total in memory is a fresh entry
// under the writer key of the next generation (8 hex characters of a counter), written through the same mechanism and
// forgotten when its write succeeded: counted once, whatever fails.
//
// Close writes every dirty total and last use one last time (no seal: the totals are current) and returns an error and
// logs a count when some could not be written. The relay calls it after the manager has stopped and flushed. A crash
// or a kill loses the counts that were taken in since the last successful write of their keys, as any in-memory buffer
// does.
//
// A last use is set only when "attribute_not_exists(at) OR at <= :at": its attributes, the ones of the index too,
// move together in that one update, the use time never moves back, and the failed condition (a newer use is stored)
// is the expected answer and no error. The last-use item stays shared by all relays: on a global table the later write
// wins, not the larger time, so the use time of a flag can be off by one flush interval plus the replication lag.
// With a last-use retention of zero the update removes exp, so the item never expires. The table must have its time to
// live set on exp; DynamoDB deletes lazily, up to 48 hours late, so the read side checks exp.
//
// The flush is bounded by Timeout, all calls together. An item that failed for a reason that may pass (throttling, a
// network error, a deadline, a missing table, a fault of the configuration such as AccessDeniedException) stays dirty
// and is sent by the next flush. An item that DynamoDB refuses for good, for THAT item (ValidationException: a key over
// its size limit, an item over 400 KB, a number that would overflow; and ItemCollectionSizeLimitExceededException), is
// DROPPED: counted, and logged on each state change of a flush that completed, with the count and the error code, never
// a key. A flush in which EVERY item was refused for good fails with the code, so that a bad table shows as a failing
// exporter and not as usage that is thrown away. A flag key that is empty, over 991 bytes (so that the sort key of a
// counter, with the writer, fits 1,024) or not valid UTF-8, and a flag set that is over 1,024 bytes, not valid UTF-8 or
// whose escaped key is over 2,048 bytes, is left out up front, counted in one log line on each state change. (An empty
// flag set name is held: its key has the prefix.) An item cannot reach 400 KB with these bounds.
//
// The last use of a flag is written the first time this process sees the flag, then at most once in ten minutes, and
// by [Exporter.Close]: it is "up to ten minutes plus one flush interval plus the replication lag" old.
//
// The newest write sets the retention: "exp" is the flush time plus the retention of the
// writer that wrote last, for a counter (a fixed bucket end plus the retention) and for a last use whose "at" is not
// older, so relays that share a table must agree on their retentions and their clocks.
//
// Errors hold no endpoint, table, key, credential or flag text: an endpoint that cannot be reached or a connection
// that broke is [store.ErrUnavailable], an answer of the service is [store.ErrReplied] followed by its error code (for
// example ProvisionedThroughputExceededException) and nothing else, and the end of the context passes through. The
// client belongs to the connection factory; the exporter closes only by writing what it holds (see [Exporter.Close]),
// and the relay does not wait for the endpoint when it starts.
package dynamodbexporter
