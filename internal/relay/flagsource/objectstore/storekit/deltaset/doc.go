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
// item with other bytes replaces the held one (a writer that reuses a version). A full read that the adapter
// says is [Primary] is authoritative: it replaces the held set by exactly what the store returned, whatever the
// versions, so a re-created item, a deleted item, or a store restored from a backup, is served at once. A [MayLag] read
// is the same unless it is older than the held state, see the next section.
//
// # Reads that may lag
//
// A full read from a replica can be older than what the relay holds (a replica that is behind, a failover to a node
// that has not received the last writes). The adapter tells with [Read].Authority where the read came from, from a
// fact it learns in the same round trip as the read (the role of the node that answered, pg_is_in_recovery(), a
// strongly consistent read); an adapter that cannot tell says [MayLag], which is the zero value. A [MayLag] read is
// older when it holds a lower version of a held item, or lacks a held live item whose update time is past the newest
// update time of the read. Such a read removes nothing, reverts nothing and never moves the mark back; it applies the
// items that are newer and the keys that are new, [Stats].StaleFullReads counts it, [Stats].Lagging is set and every
// pass reads in full ([ReasonLagging]) until a read is not older, a [Primary] read arrives, or [Config].StaleGrace
// (30 s) has passed since the first older read, when the state of the store is taken as it is (a store restored on
// purpose, or a deleted item that was the newest, behind a replica).
//
// # Removed items
//
// In [CountMode] a delete leaves no tombstone, so a read that lags could bring a removed item back. The set therefore
// remembers each live item it removed, with the version it held ([RemovedCap] items per set at most, the oldest
// forgotten first). An item of a [MayLag] read, full or delta, whose key was removed is applied only when its
// version is higher than the removed one (a real re-creation); an equal or lower version is a stale copy: it is
// ignored and counted like an older read ([Stats].StaleFullReads, [Stats].Lagging, [ReasonLagging]), and no count
// offset is taken from it, so the plan does not loop on offsets. A [Primary] read forgets the memory and is taken as
// it is, as is a read after [Config].StaleGrace: an entry older than the grace is dropped, so a replica that never
// catches up gives the old item back after the grace (the defined reset behaviour). The removals of a read taken after
// the grace are remembered too (the deleted item that was the newest), so a copy of such an item at the removed
// version waits one more grace, a newer version never. In [TombstoneMode] the held
// tombstone does the same job and nothing is remembered.
//
// # Unreadable items
//
// An item the adapter found but cannot read (a definition in a form it cannot turn into JSON) is passed with
// [Item].Unreadable. The set never applies it: a delta keeps what it holds for the key, and a full read keeps the held
// item of that key too (when none is held the key is simply absent, as on a cold start). It does not count as a
// missing item and does not change the version of the key, so a flag that was good stays served until the writer
// repairs it, and the adapter reports the item itself. Its update time moves the sync mark like that of a readable
// item (unless it is in the future): an unreadable item that is the newest would otherwise stay in the window of every
// delta. An adapter that does not read an item again while it is known to be unreadable at that update time must
// still read it when its update time changes.
//
// # Deltas that cannot be read
//
// An adapter whose delta needs something that can be missing (a secondary index) calls [Set.MarkDeltaUnavailable]
// when the delta read is refused for good, and reads the file in full in the same pass; [Stats].DeltaUnavailable and
// [Transitions] show it, and the mark ends with the next delta that commits. [Set.Held] gives the update time held for
// a key, so that an adapter that learns update times with the keys can skip reading items it holds already. A write at
// the same update time (a higher revision, a re-create over a tombstone) is not seen by a delta that skips the item. An
// adapter should skip only items older than the overlap before the store time: the delta re-reads whatever is newer, so
// a rewrite at one update time is seen at the next pass while it is recent, and an item older than the overlap is
// skipped, so that an idle pass reads no item. The remaining limit: a rewrite at the same update time of an item older
// than the overlap is seen at the next full read.
//
// # The sync mark
//
// The sync mark is the largest update time of the last full read, raised by deltas; a delta reaches back from it by
// the overlap. It is recomputed at every full read, so a bad update time cannot hold it for ever. When the adapter
// supplies the time of the store ([Read.StoreNow]), an update time more than the overlap past it is applied but does
// not raise the mark, and a later item of that key with a sane update time replaces it.
//
// An adapter MUST supply the store time with every read when its store has a clock (PostgreSQL `clock_timestamp()`,
// MongoDB `$$NOW`, Redis and Valkey `TIME`, DynamoDB the `Date` header of the response). Without it, one far-future
// update time puts the mark far ahead: every later update, and in [TombstoneMode] every tombstone, is hidden from the
// deltas until the next full read (the backstop, or the reconcile in [TombstoneMode]). It happens again at every
// cycle for as long as that item stays in the store, because each full read computes the mark from it again.
// [Stats].StoreNowSupplied and the transition [Transitions].StoreNowLost show that the time is missing. The mark is
// never compared with the clock of the relay, and the elapsed time of the relay does not stand in for the store time.
//
// Items without an update time are in no delta: while a held live item has none, every pass is a full read.
//
// # Deletions
//
// There are two modes, chosen by the adapter. In [CountMode] the store gives the count of LIVE items with each delta.
// At a full read the set remembers the offset (the store count less the live items read: zero when healthy); a delta
// commits only when the count less the live items after the delta equals that offset. Any other difference, such as
// a hard delete, makes the next pass a full read. A store whose count is constantly off by k therefore costs one full
// read and is visible as [Stats].CountOffset. If the offset changes at every full read the full reads are spaced out
// exponentially (up to 64 passes): while they are spaced out ([Transitions].SpacingStarted and SpacingEnded) a count
// mismatch does not force a full read for up to 64 passes, the deltas are still applied, and a real hard delete can
// be served for that long. A full read that is [Read.Inconsistent] is no change of the offset, so it never starts it.
// A read without a count in count mode makes every later plan a full read ([ReasonNoCount], [Stats].PassesWithoutCount)
// until a read with a count arrives.
//
// In [TombstoneMode] deletes arrive as tombstone items, which the set keeps only to refuse an older late item; a full
// read every reconcile interval drops them and the keys a hard delete left behind. Both modes
// also read fully every backstop interval.
//
// # Limits
//
// A writer whose clock is behind that of the writer that deleted an item, by less than the overlap, can re-create the
// item with an update time below the held tombstone's. The delta refuses it (an older item never replaces a newer
// one, which is what keeps a late read from bringing a deleted item back) and the item is missing until the next
// full read. A full read heals this at the reconcile ([TombstoneMode]) or the backstop.
//
// A [MayLag] store (an adapter that cannot tell the role of the node that answers) shows a deletion of its newest
// item only after the stale grace, with a full read at every pass meanwhile; a [Primary] read has no such delay.
//
// # Passes
//
// [Group.Pass] runs one pass per file at a time and gives up waiting for a busy file when its context ends. The
// store read inside it is the adapter's: it must carry its own deadline, because a read that never returns holds that
// file (the other files go on). The engine recovers a panic of the read (`guardedRead` in the polling package): the
// pass releases the file and leaves the set as it was. An adapter calls [Group.Retain] after every listing of files,
// or the group keeps the state of every file it ever saw.
//
// # Time
//
// The intervals are measured with an injected monotonic elapsed source, never compared with store times. The timer of
// a full read starts when the read is planned, so a read that fails is planned again at the next pass.
package deltaset
