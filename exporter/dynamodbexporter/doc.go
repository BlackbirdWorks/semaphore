// Package dynamodbexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to DynamoDB, as counters in time buckets and the last use of each flag, all in ONE table that
// the operator creates (the relay creates no table). The names, the keys and the bounds are those of package
// dynamoschema, which the read side shares. All times are UTC.
//
// The table has the partition key pk (S), the sort key sk (S), the time to live attribute exp (N, Unix seconds) and a
// global secondary index "last-index" on gpk (S) and gsk (S) that projects all attributes. An item of a counter
// is the totals of ONE writer for the flags of one SHARD in one bucket, packed in a map:
//
//	pk = u3#h#2026-12-09T14#<flag set>#<shard>  (or u3#d#2026-12-09#<flag set>#<shard> for a day),
//	sk = <writer>  (or <writer>#<part>), c = {<flag key>: total, ...}, v = version, exp
//
// where the shard is two lowercase hex characters, a stable hash of the flag key (FNV-1a, modulo 256, see
// dynamoschema.Shard; this also spreads the writes of one bucket over 256 partition keys instead of one), and the
// writer is 32 lowercase hex characters: 24 random ones that each Exporter makes when it first exports (a relay
// instance), and 8 of generation (see "Late records"). The reader queries the shard partition of a flag (or the 256
// partitions for a whole flag set) and sums the maps of all writers (and the items of the earlier layout, "u1#...",
// which had one item for all relays). The unreleased layout "u2" (one item for each flag and writer) is neither
// written nor read. An item of a last use is the newest use of one flag:
//
//	pk = u1#last#<flag set>, sk = <flag key>, at = Unix seconds, exp, gpk = pk, gsk = <at, 20 digits>#<flag key>
//
// Only the last uses have gpk and gsk, so the index holds no counter, and its sort order is the order of (use time,
// flag key). In a flag set name the characters "#" and "%" are written as "%23" and "%25", so no flag set can make the
// key of another. THE KEY IS THE ITEM KEY: a count never depends on anything that the exporter keeps alive.
//
// HOW THE COUNTS ARE KEPT: the exporter owns them. Export first takes EVERY record of the batch into the running
// totals of this writer (one number for each flag in each bucket of each flag set), marks the items that hold them
// dirty, and then writes every dirty item, whole, with one UpdateItem each (at most 16 in flight; DynamoDB has no
// atomic add in a batch: BatchWriteItem only puts, and a transaction doubles the write cost). Only the flags that were
// evaluated since the last flush change an item, but a changed item is rewritten whole: DynamoDB bills a write by the
// bytes of the item, one unit for each 1 KB, so many small counters in one item cost far less than one item for each.
// An item whose write was taken, or refused by the condition, is clean. An item whose write failed STAYS dirty and is
// written again by the next Export with the totals it has then. Export returns nil once the batch is counted, whatever
// the writes did (failed, refused for good, or not tried because the context ended while an earlier flush was writing):
// the manager keeps the events of an Export that failed and sends them again, so an error after the count would
// count them twice. It returns an error only when nothing was counted: a record it cannot count
// ([usagefold.ErrUnsupportedEvent], [usagefold.ErrBadRecord]), a bad table name, no client. The counting holds the
// lock of the ledger only (no call to the store is made under it); the writes of two flushes never overlap, and an
// Export waits for a flush that is writing only as long as its context lives. The failures are logged once for each
// flush,
// with counts and a class, never a key, and [Exporter.Stats] shows them (dirty items, failed and taken writes, items
// dropped).
//
// A relay that gets no new records is not called by the manager, so the exporter starts a small background loop with
// the first Export (stopped by Close): every [Exporter.RetryInterval] (one minute) it writes the items that are still
// dirty and makes the seals that are due, and only when there is something to write. Each pass has a root span of its
// own, and a panic in it is caught and logged by the poller that runs it.
//
// The roll-up of closed buckets has a loop of its own (when [Exporter.Roller] is set; the relay sets it unless the
// entry says rollUp: false), so that a long fold never delays the writes and the seals of the relay. Every
// [RollUpInterval] (spread by [Exporter.Jitter]) a round reads, for each flag set this exporter counted in since it
// started, the markers of the hourly and daily buckets that are due (a window of [dynamoschema.RollUpHorizon], in
// batches of 100 keys, eventually consistent reads) for the buckets whose due pass it has not seen covered (it keeps,
// for each bucket in the window, the highest pass it has seen in a marker or made itself, so that it asks about a
// bucket again only when a higher pass is due; [Stats.RollUpMarkerReads] counts the keys), and folds each bucket whose
// marker does not cover the pass that is due now ([dynamoschema.PassDue]: passes 1 to 4, see the constants of
// [dynamoschema]). It goes by the clock and never by what this relay counted, so a fleet that was replaced between the
// count and the first pass still folds. A fold takes the claim item of the bucket with a conditional write for
// [dynamoschema.ClaimLife] (a live claim of another relay: [Stats.RollUpSkippedClaim]), then folds that one bucket
// ([Stats.RollUpPasses]). The claim only saves work: two regions may both take it and both fold, which the fold allows,
// because it is a pure function of the packed items and writes absolute values. A failed bucket ([Stats.RollUpFailed])
// does not stop the newer ones and is tried again in the next round; the loop logs one line for each class of failure
// (the error code) when it first shows (and one when the rounds work again), not one for each bucket or round. A flag
// set that no relay of this process counted in is not folded by it: another relay that counts in it does, or the
// command line (semaphore-cli usage rollup). [Exporter.Close] cancels the loop and a fold that is out, and does not
// wait for it: every call of the fold ends with its context. The fold has no bound of its own; each call to AWS keeps
// the request timeout of the client. The roll-up needs dynamodb:Query, BatchGetItem, BatchWriteItem and UpdateItem on
// the table; without them a round fails and reads stay right on the packed items.
//
// WHY ONE ITEM FOR EACH WRITER: on a DynamoDB global table each replica takes writes and a conflict keeps the later
// write of the WHOLE item. Two relays that add to one shared item through two replicas then lose counts. Here an item
// has one writer, and the writer sets the map to its running totals ("SET c = :c, v = :v"), never adds: the later
// write of one writer holds the larger totals whichever replica takes it, a repeat of a write changes nothing, and the
// sum over the writers is exact once the replication is done. A restarted relay is a new writer: the old totals stay
// and are summed.
//
// The version v of an item starts at 1 and grows by one for every write attempt whose content differs from the one
// before (a retry with nothing new keeps it). The condition of a counter is "attribute_not_exists(v) OR v <= :v". A
// refusal means that a newer version of this same writer's item is stored (a request that arrived late; the writer id
// is random for each process and never reused), so it is a success. A damaged item (v not a number) is refused too and
// cannot be told apart from it without reading the item: it counts as written; the exporter never reads.
//
// SIZE: an item stays under 300 KB (the service refuses 400 KB), computed from the real sizes of the flag keys and the
// numbers. When the totals of a writer in one shard would pass it, the flags that come later go to a further item of
// the same writer (sk = <writer>#<part>); a flag keeps its part for the life of the bucket in the process, so no flag
// is in two parts. The reader sums every item of the partition and needs no knowledge of parts.
//
// A closed bucket (its end plus one hour) is SEALED: before a clean item of it is forgotten it is written once more.
// That heals a delayed older request that reached another replica before the seal and overwrote a newer version by
// last-writer-wins (or a replica with a clock that is behind). It does not heal a request that is delayed past the
// seal. A seal that fails keeps the item. A dirty item is never forgotten, except by the age cap: an item that stayed
// unwritten for more than 24 hours after its bucket closed is dropped, logged with the count, and counted in
// [Stats.Aged], so that a store that stays down does not grow the memory for ever (about 100 bytes for each flag and
// bucket).
//
// Late records: a record of a bucket that is past its end plus one hour and has no item in memory goes to a late item
// under the writer key of the next generation (8 hex characters of a counter): ONE item for each (bucket, kind,
// shard) in the process, written through the same mechanism (absolute totals, rising version) and kept in memory
// until it is clean, has had no record for an hour and is sealed (or the age cap), so a stream of late records
// rewrites that item instead of making one for each batch. After it is forgotten, a later late record makes a new one.
// A late item is sealed once it has had no record for an hour, like a closed bucket.
//
// Close stops the background loop, writes every dirty item and last use one last time (no seal: the totals are
// current) and returns an error and logs a count when some could not be written. The relay calls it after the manager
// has stopped and flushed. A crash or a kill loses the counts that were taken in since the last successful write of
// their keys, as any in-memory buffer does.
//
// A last use is set only when "attribute_not_exists(at) OR at <= :at": its attributes, the ones of the index too, move
// together in that one update, the use time never moves back, and the failed condition (a newer use is stored) is the
// expected answer and no error. The last-use item stays shared by all relays: on a global table the later write wins,
// not the larger time, so the use time of a flag can be off by one flush interval plus the replication lag. With a
// last-use retention of zero the update removes exp, so the item never expires. The table must have its time to live
// set on exp; DynamoDB deletes lazily, up to 48 hours late, so the read side checks exp.
//
// The flush is bounded by Timeout, all calls together. An item that failed for a reason that may pass (throttling, a
// network error, a deadline, a missing table, a fault of the configuration such as AccessDeniedException) stays dirty
// and is sent by the next flush. An item that DynamoDB refuses for good, for THAT item (ValidationException: a key
// over its size limit, an item over 400 KB, a number that would overflow; and
// ItemCollectionSizeLimitExceededException), is DROPPED: counted in [Stats.Refused], and logged
// once, with the count and the error code, never a key. Throttling, AccessDeniedException, a network error and a
// missing table are NOT "for good": they stay dirty and are tried until the age cap. A dropped item is never written
// again and never sealed, so nothing smaller than what it stored before ever replaces it; its totals stay in memory.
// The flags it held count into a fresh item (a new part) from then on with the counts since the drop, so the sum of
// the reader is what was stored before plus those. Counts that were not stored when the item was dropped, and records
// that were counted into it while the refused write was out, are lost. A flag key that
// is empty, over 1,003 bytes (the limit of the sort key of a last use, which holds it) or not valid UTF-8, and a flag
// set that is over 1,024 bytes, not valid UTF-8 or whose escaped key is over 2,048 bytes, is left out up front,
// counted in one log line on each state change. (An empty flag set name is held: its key has the prefix.) The size
// budget keeps an item under 400 KB.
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
