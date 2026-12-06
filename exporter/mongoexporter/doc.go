// Package mongoexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to MongoDB, as counters in time buckets in two collections. This is the write side: reading
// the counters back is not available for MongoDB yet.
//
// With the key prefix p, the collections are p_buckets and p_last (the prefix is 1 to 182 characters of [A-Za-z0-9_],
// so that the longer name stays within the 255 bytes of a namespace; the default is "semaphore_usage"). All times are
// UTC. A document of p_buckets is one flag in one bucket:
//
//	{s: flag set, r: "h" or "d", b: bucket start in Unix seconds, f: flag key, n: count, exp: Date}
//
// and a document of p_last is the newest use of one flag:
//
//	{s: flag set, f: flag key, at: Unix seconds, exp: Date}
//
// The flag key is a value, never a field name, so keys with a dot or a dollar sign need no care. The exporter creates
// the indexes at its first flush (unique on the key fields, a TTL index of zero seconds on exp, and a scan index on
// p_last), and again at most once an hour and after a failed flush: a collection that was dropped while the relay
// runs is made again by the next upsert WITHOUT its indexes, and the hourly check puts them back. When the user of the
// relay may not create indexes (the server answers the command with an error) the exporter logs it once and writes
// on: the operator creates the indexes with the statements of the user guide.
//
// One flush is one unordered BulkWrite of upserts on each collection, p_last first: a failure of the second call after
// the first one succeeded leaves only a last use that a repeat writes again with the same value ($max), never a count
// twice. A bulk write that fails only with duplicate key errors (two relays upsert the same new key at once) is
// tried once more with the operations that failed, and only those.
//
// Counts are AT LEAST ONCE: a flush that failed after some of its operations were applied is sent again, and those
// counts add twice.
//
// Errors hold no address, user, database, collection or flag key: a connection that cannot be made or broke is
// [store.ErrUnavailable], an answer of the server is [store.ErrReplied] followed by its numeric error code (for
// example 13 for Unauthorized) and nothing else.
package mongoexporter
