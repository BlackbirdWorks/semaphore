// Package deltaset is the in-memory state that lets a datastore adapter read only what changed since the last pass.
//
// An adapter whose datastore keeps one item per flag (DynamoDB, MongoDB, PostgreSQL, Redis keys under a prefix,
// Valkey) holds a [Group] with one [Set] per flag file. Each pass the adapter calls [Group.Pass]; inside it asks
// [Set.Plan] whether to read the whole file or only the items updated since a time, performs the read itself, and
// hands it back as a [Read] through [Set.Full] or [Set.Delta]. The [Result] says whether the pass committed or a full
// read is needed, whether the live content changed (so the adapter can answer not modified without assembling the
// file), and which states changed. The adapter assembles the flag file from [Set.Live].
//
// # Versions and the apply rule
//
// Every item has a version: the update time its writer set, in UTC milliseconds, and an optional revision. In a delta
// the greater version replaces the held item; an older item is refused; at one version a tombstone wins and a live
// item with other bytes replaces the held one (a writer that reuses a version). A full read is authoritative: it
// replaces the held set by exactly what the store returned, whatever the versions, so a re-created item, or a store
// restored from a backup, is served after the next full read.
//
// # The sync mark
//
// The sync mark is the largest update time of the last full read, raised by deltas; a delta reaches back from it by
// the overlap. It is recomputed at every full read, so a bad update time cannot hold it for ever. When the adapter
// supplies the time of the store ([Read.StoreNow]), an update time more than the overlap past it is applied but does
// not raise the mark. Without it, one far-future update time hides later updates from deltas until it is rewritten.
// The mark is never compared with the clock of the relay. Items without an update time are in no delta: while a held
// live item has none, every pass is a full read.
//
// # Deletions
//
// There are two modes, chosen by the adapter. In [CountMode] the store gives the count of LIVE items with each delta.
// At a full read the set remembers the offset (the store count less the live items read: zero when healthy); a delta
// commits only when the count less the live items after the delta equals that offset. Any other difference, such as
// a hard delete, makes the next pass a full read. A store whose count is constantly off by k therefore costs one full
// read and is visible as [Stats].CountOffset. If the offset changes at every full read the full reads are spaced out
// exponentially (up to 64 passes). In [TombstoneMode] deletes arrive as tombstone items, which the set keeps only to
// refuse an older late item; a full read every reconcile interval drops them and the keys a hard delete left behind.
// Both modes also read fully every backstop interval.
//
// # Time
//
// The intervals are measured with an injected monotonic elapsed source, never compared with store times. The timer of
// a full read starts when the read is planned, so a read that fails is planned again at the next pass.
package deltaset
