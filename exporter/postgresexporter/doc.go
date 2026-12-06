// Package postgresexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to PostgreSQL, as counters in time buckets in two tables. The relay does not create the
// tables: the operator creates them (the page of the exporter in the user guide has the statements), and a flush
// into a missing table fails with [ErrMissingTables].
//
// With the table prefix p, one flush is one transaction of two multi-row upserts (all times UTC, the rows sorted by
// key so that replicas that flush the same keys take the row locks in the same order):
//
//	p_buckets (flag_set, res, bucket_start, flag, n, expires_at)   one row per flag and bucket; n adds up
//	p_last    (flag_set, flag, last_used, expires_at)              the newest use of each flag; it never moves back
//
// res is 1 for an hourly bucket and 2 for a daily bucket. The expiry of a row never moves back; a NULL expiry of the
// last use (a last use retention of zero) never expires.
//
// PostgreSQL has no time to live. After a flush that had usage records, and at most once an hour by the injected clock
// after a delete that worked, the exporter deletes the rows whose expires_at is in the past, in a transaction of its
// own. A failed delete is tried again at the next flush, is logged when it starts and when it ends, and never fails the
// flush, so the counts of the flush are not sent twice. A flush with no records deletes nothing: with no usage, expired
// rows stay until the next flush (the readers skip them).
//
// Counts are AT LEAST ONCE: a flush whose commit the relay did not see is sent again and counts twice.
//
// Errors hold no address, user, table name or statement: a connection that cannot be made or broke is
// [store.ErrUnavailable], an answer of the server is [store.ErrReplied] followed by its five character SQLSTATE and
// nothing else, and a missing table is [ErrMissingTables].
package postgresexporter
