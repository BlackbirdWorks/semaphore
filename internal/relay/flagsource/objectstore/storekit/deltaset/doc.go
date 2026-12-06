// Package deltaset is the in-memory state that lets a datastore adapter read only what changed since the last pass.
//
// An adapter whose datastore keeps one item per flag (DynamoDB, MongoDB, PostgreSQL, Redis, Valkey) holds one [Set] per
// flag file. Each pass the adapter asks [Set.Plan] whether to read the whole file or only the items updated since a time,
// performs the read itself, and hands the items back through [Set.Full] or [Set.Delta]. The set answers whether the pass
// committed or a full read is needed. The adapter assembles the flag file from [Set.Live], so the engine keeps seeing one
// object per file.
//
// # Versions and the apply rule
//
// Every item has a version: the update time its writer set, in UTC milliseconds, and an optional revision. An item
// replaces the held one only when its version is greater; the same update time with a different revision is decided by
// the greater revision; an identical version is no change. An older item never replaces a newer one. The high water
// mark is the largest update time seen in values of the store, never the clock of the relay, and never decreases.
//
// # Deletions
//
// There are two modes, chosen by the adapter. In [CountMode] the store gives an exact count of live items with the
// delta: a count that disagrees with the held count after the delta makes the next read a full one ([ExpectedCount] is
// the rule). In [TombstoneMode] the store has no cheap count: deletes arrive as tombstone items, and a full read every
// reconcile interval removes the keys a hard delete left behind. Both modes also read fully every backstop interval, which
// catches what no count can see (a hard delete paired with an insert that the delta missed).
//
// # Time
//
// The intervals are measured with an injected monotonic elapsed source, never compared with store times. A count that
// still disagrees after a full read (a store whose count and contents differ) does not make every pass a full read: the
// full reads back off exponentially, up to a cap of passes, and [Stats] exposes it.
package deltaset
