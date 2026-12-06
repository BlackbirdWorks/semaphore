// Package mongoexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to MongoDB, as counters in time buckets in two collections. The read side is the adapter
// package mongostore (sdk/v1/usage/adapters/mongostore); both use package mongoschema for the names, the keys and the
// error classes, and a test here pins that both accept the same key prefixes.
//
// With the key prefix p, the collections are p_buckets and p_last (the prefix is 1 to 183 characters of [A-Za-z0-9_],
// so that the longer name stays within the 255 bytes of a namespace; the default is "semaphore_usage"). All times are
// UTC. A document of p_buckets is one flag in one bucket:
//
//	{_id: {s: flag set, r: "h" or "d", b: bucket start in Unix seconds, f: flag key}, n: count, exp: Date}
//
// and a document of p_last is the newest use of one flag:
//
//	{_id: {s: flag set, f: flag key}, at: Unix seconds, exp: Date}
//
// THE KEY IS THE _id. MongoDB keeps a unique index on _id on every collection, also on one that it makes again on an
// upsert after the collection was dropped, so a count never depends on an index that the exporter has to keep alive:
// the upsert of a key is always one document, and a count is never split. The fields of the _id have a fixed order
// (a document is equal to another only with the same fields in the same order; the exporter writes an ordered
// document).
// The flag key is a value, never a field name, so keys with a dot or a dollar sign need no care.
//
// READ SIDE: the key fields are read through their paths in the _id, and are NOT repeated at the top
// of the document. A real server (MongoDB 9, checked with explain) serves these from plain, non-unique indexes on the
// dotted paths, with no collection scan and no sort stage:
//
//   - buckets of a flag set and resolution in a range of bucket starts, optionally for a list of flags, ordered by flag
//     and then bucket start: filter on _id.s, _id.r, _id.b (and _id.f with $in), sort {_id.f: 1, _id.b: 1}; index
//     "read" on (_id.s, _id.r, _id.f, _id.b);
//   - last uses of a flag set in the order (use time, flag), paged by a position: filter on _id.s, sort {at: 1,
//     _id.f: 1} with the simple collation, a cursor as {at > x} or {at = x, _id.f > y}; index "scan" on (_id.s, at,
//     _id.f), made with the simple collation, so the query must name it too.
//
// The exporter creates four HELPER indexes, each with its own command, at its first flush, after a failed flush, and
// at most once an hour (the injected clock) otherwise: "read" and "exp_ttl" (a time to live of zero seconds on exp) on
// p_buckets, "scan" and "exp_ttl" on p_last. They are helpers only. A missing one never corrupts a count: without
// "exp_ttl" the documents of that collection never expire (the collection grows), without "read" or "scan" the reads
// of the adapter are slow. A collection that was dropped while the relay runs is made again by the next upsert
// with the _id index only, and the next check (at most an hour later) makes the helpers again. An operator may make
// the helpers (the user guide gives the statements). When the server refuses one (code 85 or 86 for an index of the
// operator under our name with other options, code 13 for a user that may not create indexes) the exporter logs it
// once, when it starts and when it ends, with the ROLE of the index (never a collection or index name), and writes on.
// The collection must have the default (simple) collation, as the exporter makes it: the _id compares bytewise.
//
// One flush is one unordered BulkWrite of upserts on each collection, p_last first. The driver splits a large bulk
// into several commands. A failure of the second call that applied no operation before it failed (the first call
// succeeded) leaves only a last use that a repeat writes again with the same value ($max, idempotent), never a count
// twice. A bucket bulk that applied some operations before it failed is counted again by the repeat: see the next
// paragraph. An operation that fails with a
// duplicate key (two relays upsert the same new key at once) is tried once more, and only those that failed.
//
// An operation that the server refuses for a reason that no repeat changes, as ONE operation of the bulk (a write
// error with the code 121, a validator of the collection; 10334, a document over the BSON size limit; 14, a count that
// holds no number; 2, a count that would overflow) is DROPPED: counted, and logged on each state change with the count
// and the numeric code, never a key; the flush reports success for the rest. The driver has no category for this, so
// the set is explicit; any other code fails the flush. A bulk whose operations were ALL refused for good (a validator
// that refuses every document, a server that answers 2 or 14 to every upsert) FAILS the flush with the code, as the
// refusal of a server does, so that the manager counts it and backs off: a success would discard all usage for ever.
// This holds for a bulk of one operation too: the shapes that are known to be bad are left out up front, so the lone
// refusal has an unknown cause, and failing (a retry for ever) is the honest answer. When only some operations were
// refused, the rest is applied and the flush succeeds. There is no stat of the drops: the log record of the state
// change holds the count of the flush and the count since the start. A flag set or key that is not valid UTF-8 or is
// longer than 1024 bytes (the bound of the PostgreSQL exporter) is left out up front, counted in one log line on each
// state change.
//
// Counts are AT LEAST ONCE: when the answer to a flush is lost (a network error or a deadline, also in the middle of a
// bulk that the driver split into several commands), or a write concern or a command fails, or a write error has a
// code that is not known to be permanent, the flush fails as a whole and its manager sends it again, so the counts of
// the operations that were applied are added again, as for the Valkey exporter (HINCRBY is not idempotent either).
//
// The write concern must acknowledge writes: with w=0 the driver answers a bulk write that the server refused with no
// error, so the counts would be taken for stored. The relay refuses a URI with w=0 when it makes the client of the
// exporter (the first flush fails with [ErrUnacknowledged], whose text names nothing), and [ClientDatabase] fails a
// bulk whose result is unacknowledged with the same error. Any other write concern, "majority" and journaling
// included, is fine. The client is made in a goroutine, so that a URI whose setup blocks (mongodb+srv does DNS
// lookups that take no context) fails the flush at its timeout, which starts before the setup; the client that
// arrives late is kept for the next flush (closed instead when Close came first), at most one setup is in flight, and
// Close waits for a disconnect at most [Exporter.CloseTimeout] (then it returns [ErrCloseTimeout]).
//
// Errors hold no address, user, database, collection or flag key: a connection that cannot be made or broke, and a
// server that cannot be selected (also when its timeout is the flush timeout) are [store.ErrUnavailable], an answer of
// the server is [store.ErrReplied] followed by its numeric error code (for example 13 for Unauthorized) and nothing
// else. A collection that is dropped WHILE a flush runs fails that flush (code 175, a query killed), and its repeat can
// count again what was applied (at least once). The selection of a server that ends at its timeout is reported as
// unavailable, unlike the PostgreSQL exporter, which passes the end of a connect deadline through.
package mongoexporter
