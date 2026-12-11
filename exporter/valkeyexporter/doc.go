// Package valkeyexporter implements the exporter that writes the usage records of the flags (see
// [exporter.UsageEvent]) to Valkey or Redis as counters in time buckets, so that the usage of a flag over a period, a
// series over time, and the flags that were not used since an instant can be read from the store with plain commands.
//
// For each flag set and each flush it writes, in one MULTI/EXEC transaction for each 500 flags (all times UTC):
//
//	HINCRBY  <prefix>:{<flagSet>}:h:<YYYY-MM-DDTHH>  <flagKey> <count>   hourly bucket (when hourly retention is on)
//	HINCRBY  <prefix>:{<flagSet>}:d:<YYYY-MM-DD>     <flagKey> <count>   daily bucket (when daily retention is on)
//	EXPIREAT <each bucket key of the flush>          <bucket end + retention>
//	ZADD     <prefix>:{<flagSet>}:last GT <unix seconds> <flagKey>        last use, only moves forward
//	EXPIREAT <prefix>:{<flagSet>}:last <now + longest retention>
//	ZREMRANGEBYSCORE <prefix>:{<flagSet>}:last -inf (<now - longest retention>
//	SET      <prefix>:{<flagSet>}:m:<relay>[-<n>] <id> EX 7200            delivery marker of this transaction
//
// A flag set with more flags is several transactions, each with the housekeeping commands, its own marker (number n of
// the transaction, none for the first) and the flags that sort in its range: up to eight go in one round trip. A
// reply of READONLY (the connection points at a replica) puts the exporter in a read-only state: [Exporter.ReadOnly].
//
// The exporter keeps no state: no disk, and no coordination between relay replicas. Replicas only send atomic
// increments, so the counts of replicas add up on the server.
//
// Key layout. The hash tag {flagSet} puts every key of one flag set in one cluster slot, so a pipeline and a later
// multi-key read work on a cluster; the price is that one flag set is one slot (a very hot flag set loads one node).
// The flag set name is escaped (%, { and } as %25, %7B and %7D, an empty name as %) so that the tag is never empty or
// cut short, and two flag sets never share a key. The prefix may not hold braces.
//
// The bucket of a record is the bucket of its lastUsed instant: a record is one count for a window of about a minute,
// and it is not split across an hour or day boundary.
//
// Retention counts from the end of the bucket: EXPIREAT bucket end + retention, so a bucket disappears exactly that
// long after its period whatever late writes touch it. Memory is bounded: the buckets expire, and the "last" sorted
// set loses the members older than the longest retention at each flush and expires itself that long after the last
// flush of the flag set (EXPIREAT with the clock of the relay, never a relative EXPIRE).
//
// Rolling change of LastUsedRetention. Replicas do not coordinate, so during a rolling restart replicas of the old and
// the new setting write to the same key. Zero (never prune) sends PERSIST with every flush, so an expiry that a replica
// of the old setting put back is removed again at the next flush of the new one, and no expiry outlives the old
// replicas. A finite retention cannot be told from "never" without coordination, so a replica of the old finite setting
// can still prune members older than its retention while it runs: data the new setting wanted kept can be lost for
// the members that are older than the old retention, and only until every replica runs the new setting. Roll a change
// from finite to never (or to a longer retention) with that in mind; the change itself needs no data migration.
//
// Failure behaviour: the transaction of each flag set goes out in a pipeline of its own (a cluster call must stay in
// one slot), and the exporter reads the answer of each transaction. A set that EXEC committed is done and is never sent
// again, also when a command inside it failed as it ran (WRONGTYPE on a key of another type): the server applied the
// others, and the counts of the failed commands are lost. A set that the server refuses for good (NOPERM, ERR) is
// dropped; both are added to [Exporter.Dropped] and logged at WARN when a flush first drops some, and at INFO when a
// flush drops none again, with the error code and the numbers, never a key. A set that was not committed and may pass
// (a connection that broke, LOADING, BUSY, TRYAGAIN, CLUSTERDOWN, MOVED) is sent again once in the same flush, alone;
// after a lost answer only when its marker is absent (see below).
// A flush that still has such sets fails with [ErrBatch]; its manager then sends the whole batch again. The flush is
// bounded by Timeout (default [storekit.DefaultCloudRequestTimeout]). The sets are sent one after the other under that
// one deadline: a set whose node does not answer uses it up, so the sets after it wait for the next flush, which sends
// that set last; the flush that first meets such a node is the only one that holds healthy sets back.
//
// Before any count is sent, each flush proves that the server accepts transactions (MULTI and DISCARD, one round trip,
// keyless: on a cluster the client picks one node). A refused MULTI fails the flush with [ErrTransactionsRefused] and
// sends nothing, so a refused probe means this flush sends no counts. A successful probe does not promise more: a node
// that refuses MULTI later (another node of a cluster, or the same node after its permissions changed) is met when its
// set is sent: the commands run without a transaction, the ones that applied count once, the ones that failed are added
// to [Exporter.Dropped] (the folded commands cannot be sent alone without risking the applied ones), and the flush
// fails.
//
// A flush costs the probe of the transaction and one transaction for each 500 flags of a flag set, up to eight
// transactions of a flag set in one round trip, whatever the number of flags; [Exporter.RoundTrips] counts the round
// trips, with the read of the role at the first connection (a flush of 10,000 flags of one set that the server takes
// at the first try is five: the role, the probe and three trips; a refused marker, a resend and the reads of markers
// add trips).
//
// At the first connection the exporter reads ROLE of a client that is not in cluster mode: a replica makes the first
// flush send one transaction before the rest. The read-only state ([Exporter.ReadOnly]) and its warning come only
// when that write is refused with READONLY: a replica that accepts writes logs nothing. A failed ROLE is ignored.
//
// The exporter remembers the records of the sets that a failed flush wrote, so that the manager's resend (the whole
// batch) skips them ([Exporter.Remembered]). Every set is written in the flush that carries it and no set waits for
// another. The memory is capped ([Exporter.MaxRemembered], default 65,536 records) with this rule:
//   - a flag set that did not pass stays for the resend, also over the cap, until it has failed three flushes in a row
//     and its first failure of that run is at least a minute old (read from [Exporter.Now]). The retry of the manager
//     calls Export for each attempt, so three attempts can be less than a second: a short outage is kept for the
//     resend, as long as it is shorter than a minute or than three flushes. A pass resets the run, and a flush that
//     never reached the sets (a failed dial or probe) counts for no set;
//   - over the cap, a set that meets both conditions is dropped: its counts are added to [Exporter.Dropped], one WARN
//     logs it, and its records are skipped from then on. When no set is left to resend, the flush returns nil, the
//     manager ends the batch and the memory clears (one INFO);
//   - a server that refuses MULTI after the probe runs the commands without a transaction: those records are applied,
//     only the error keeps the batch. Over the cap, the third flush in a row that stays over it returns nil and
//     releases them (one WARN); nothing is lost and nothing counts twice;
//   - the memory belongs to one batch. The exporter keeps a pointer to each record of the failed batch and knows a
//     resend by them: a batch that holds none of them is a new one (the manager ended the old one without a call, for
//     example with retry.onExhausted drop), and the failure runs and the remembered records of the old batch are
//     released before it is exported.
//
// Bound: the records that count against the cap are at most the cap after a failed flush, except while a set is kept
// that failed fewer than three flushes in a row or for less than a minute, or for the first two flushes in a row over
// the cap of the case without MULTI. Then the memory holds at most the records of the open batch, which the manager
// limits ([exporter.Config] MaxQueuedEvents). A set that stays down is dropped at its first failed flush that is a
// minute old and at least the third; sets that start to fail one after the other can keep the memory over the cap for
// longer, each for its own run. Besides the remembered records the exporter keeps one pointer for each record of the
// open batch and one counter for each flag set of it; they go with the batch, and a record that the queue of the
// manager evicted is forgotten at the next flush. A flush that ended before it sent a flag set (its context ended) does
// not count as a failure of that set. A record is never counted twice by this memory.
//
// Lost answers and the marker. Each transaction ends with one more command, SET <prefix>:{<flagSet>}:m:<instance> <id>
// EX 7200, so the marker holds the id of the transaction exactly when the transaction was applied (same slot as the
// other keys of the set). There is one marker key for each flag set and exporter instance, not one for each
// transaction: the instance is a random name of the exporter, the id is that name and a number, new for each
// transaction, and neither holds a flag name or other record content. The TTL is relative (the clock of the server
// decides, not the one of the relay) and lasts two hours, so the server holds at most one small key for each flag set
// and relay, and the key of a relay that is gone expires by itself.
//
// When the answer of a transaction is lost (the connection broke, the deadline ended, or EXEC answered something that
// is not the answer of a transaction) the server may or may not have applied it. The exporter freezes the records that
// transaction carried. The next attempt for that set, in the same flush or a later one, first reads the marker with one
// GET, before anything else is sent for that set (so no later transaction can overwrite the marker unread). The value
// is the id of the frozen transaction: delivered, and only those records are written; any other value or none: not
// delivered. A marker proves the records of the transaction that wrote it and no others. The records that came for the
// same flag set after that transaction are sent as a new transaction (the event store hands back everything that is
// pending), and when the marker is absent everything is sent as one new transaction. A refusal that the server answered
// (LOADING, a failed login) is not a lost answer and costs no read. If the read fails, the set stays for the next flush
// and is not sent blindly; the records that arrive meanwhile wait with it; the cap rule above still ends it.
//
// Age of an attempt. The marker lives two hours on the server, and a frozen attempt can stay queued longer than that (a
// server that is down for hours, a kept batch). An absent marker proves "not delivered" only while the marker could
// still be there, so the exporter notes when each attempt was sent and trusts an absent marker for the TTL less ten
// minutes of slack (110 minutes, read from [Exporter.Now] after the read). The age starts at the send, which is the
// conservative end: the TTL of the marker starts when the server runs EXEC, never before the send, so the age that the
// exporter reads is never smaller than the age of the marker. The slack covers the steps of the clock of the relay and
// the scheduling of the flush. For an older attempt an absent marker is unknown: the transaction may have been applied
// and its marker expired. Its records are not sent again; their counts are added to [Exporter.Dropped] and one WARN
// for the flush logs them (unconfirmed_sets). A marker that holds the id of the attempt means delivered at any age.
// The price is a count that may be missing, never a count that is added twice. An attempt keeps only the records that
// the queue of the manager still holds: a record that the queue evicted is counted by the manager and is neither sent
// again nor added to Dropped.
//
// A server that evicts keys before their TTL (maxmemory with a volatile-* or allkeys-* policy) can evict a marker
// early, and then an absent marker of a young attempt means "not delivered" wrongly. The exporter cannot see an
// eviction, and does not try to: such a server evicts the usage keys, which are volatile too, so its usage data is
// already lossy. Use noeviction, or a policy that spares these keys.
//
// What a flag set still owes. One function ([Exporter.owed]) answers it for every transaction of a flush: the records
// of the set in this flush that no marker proved and no earlier round wrote. Each round of a flush, the repeat without
// a marker and the frozen part of an attempt ask it again, so a record that a marker proved delivered is never sent a
// second time, also when the transaction for the rest of the set fails and the flush repeats it. A frozen attempt
// carries exactly the records its transaction sent. The frozen records are pointers into the open batch, so their
// memory is bounded by the queue of the manager ([exporter.Config] MaxQueuedEvents), not by the cap; they go when
// the set is settled, dropped or evicted.
//
// A user without the permission for the marker commands. A server that refuses the marker SET (a missing permission,
// as with the list of commands of versions before the markers) makes the exporter send the same set again at once
// without a marker: nothing is lost, and nothing is dropped. The exporter then runs without markers, which is the
// behaviour of versions before them: a lost answer is repeated, so a count can be counted twice. It logs one WARN that
// names the commands to grant (SET and GET), shows the state through [Exporter.MarkerRefused], asks the server for a
// marker again once every ten minutes, and logs one INFO when the server accepts it. A refused GET is the same: the
// outcome of the lost answer cannot be known, so the set is repeated; that refusal stays until a GET is answered, an
// accepted marker SET does not clear it. A server that checks the permission only when
// EXEC runs the marker SET answers NOPERM for that command inside the EXEC answer, after the other commands were
// applied: the set is counted as delivered and not sent again, the exporter runs without markers as above, and nothing
// is logged as dropped.
//
// What counts can still be wrong. Dropped is the sum of the counts that the server refused, of the sets that the cap
// dropped, and of the attempts that the safe age gave up. A set dropped at the cap can be on the server only when its
// outcome was never read: the WARN names the number of such sets (unconfirmed_sets), the sets whose last attempt had a
// lost answer and whose marker the exporter could not read in three flushes over a minute. The cap drops a frozen part
// without one last read of its marker (the read would need the client in the failure path); a delivered part that was
// never read is therefore counted in Dropped, and only that case. The same holds for an attempt whose absent marker is
// older than the safe age (see above): its counts are in Dropped and the WARN counts it in unconfirmed_sets, and it can
// be on the server, below the cap too. A dropped set with no unconfirmed mark was refused or never applied.
//
// A matching marker proves that EXEC ran, not that every command in it succeeded. When the answer was lost and one
// command failed for good inside the transaction (a HINCRBY on a key of another type), that refusal is not read and not
// counted; with the answer the exporter counts it.
//
// Five cases remain at least once or unreported: a transaction that the server runs after the exporter read its marker
// as absent (a command still in flight on a connection that the exporter had given up and replaced: on one connection
// the probe of the next flush queues behind the stale EXEC, so a slow server is covered, but a dropped and re-dialled
// connection is not), a rebuild of the exporter (a restart or a configuration reload) between a failed flush and its
// resend, which loses the memory and the markers it held, and a server that refuses the marker commands (see above).
// Two more: a user whose SET is refused only when EXEC runs (an ACL change between the queueing and EXEC) with the
// answer lost: the counts are applied, the marker is absent, and the set is sent again; and a server that evicts the
// marker early (see above). A refusal for good is never repeated. Counts are not exact in these cases only.
package valkeyexporter
