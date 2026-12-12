// Package segments writes the members of dynamic segments to the Valkey, Redis or DynamoDB store that the relay reads
// them from. You give it the name of a segment and the members it must have; it reads what the store holds, compares,
// and changes only the difference.
//
//	writer, err := segments.New(valkeystore.New(client), []segments.Definition{
//		{Name: "beta-testers", Layout: segments.LayoutKeys, Mode: segments.ModeLookup},
//		{Name: "vip", Mode: segments.ModeSnapshot, VersionKey: "semaphore:segment:vip:version"},
//	})
//	report, err := writer.Set(ctx, "vip", []string{"ada", "grace"})
//
// # Segments, layouts and modes
//
// A segment is a named list of ids (user ids, say) that a flag rule asks about: "is this id in the segment vip?". A
// [Definition] says how the list is stored. The layout is the shape: set keeps all members in one set (the default),
// keys keeps one key per member, under a prefix (it needs the lookup mode, and a full [Writer.Set] has to scan the
// keys of the prefix to find the members to remove). The mode is how the relay reads it: lookup asks the store for
// each id and caches the answer, snapshot pulls the whole list into memory.
//
// # Building a Writer
//
// The writer works over a store adapter, which wraps a client that you own and close yourself. Give the client the
// OpenTelemetry instrumentation of your choice and every command is a span.
//
//   - Valkey: valkeystore.New (package adapters/valkeystore) over a valkey-go client (a node, a sentinel set or a
//     cluster).
//   - Redis: redisstore.New (package adapters/redisstore) over a go-redis client with retries off (the adapter checks
//     it).
//   - DynamoDB: dynamodbstore.New (package adapters/dynamodbstore) over a DynamoDB client and the table of the relay.
//
// [NewFromDocument] builds the definitions from the segments file of the relay.
//
// # Changing members
//
//   - [Writer.Add] and [Writer.Remove] change some members and leave the others alone. They never read the whole
//     segment: use them for a change.
//   - [Writer.Set] makes the members exactly the given list: the entire thing. It reads the segment, compares, and
//     writes only the difference.
//   - [Writer.Diff] computes what Set would do and writes nothing. Look at the [Diff] (the counts, the ids), then call
//     [Diff.Apply] to do it. Apply takes the lock, reads the segment again, and returns [ErrStale] without writing
//     when the segment changed since the diff.
//
// The same list again writes nothing and announces nothing. Every call returns a [Report] of counts, never of ids.
//
// # What the relays see, and when
//
// A lookup segment changes in place, member by member, and the version key is never written: a relay sees the change
// when its cached answer for an id expires, and when it follows the metadata (see [Meta]) it drops its cache sooner.
// A snapshot segment is written, then announced once: the version key when the definition has one, and always the
// metadata version, so that relays pull the list again. A snapshot set whose changed share reaches [WithSwapShare]
// (half by default) is replaced with an atomic swap, so no reader sees a half-written set.
//
// # The lock
//
// One writer of a segment at a time: a call takes the lock of the segment (a key with a life of one minute, see
// [DefaultLockTTL]) and a second writer fails with [ErrWriterRunning]. A call renews the lock a third of its life at a
// time while it works, however slow its input is. A writer that was killed leaves the lock, which frees the segment
// after a minute. [Writer.Diff] takes no lock: it only reads.
//
// # Errors
//
//   - [ErrReadOnly]: the endpoint is a replica and refused the write; nothing was written and a repeat fails the same
//     way. Point the writer at the writable endpoint; on a Global Datastore that is the primary region.
//   - [ErrNoPermission]: the ACL of the store user refused a command; the text names it. A repeat fails the same way:
//     change the ACL (see the writer ACL in the user guide).
//   - [ErrLockLost]: another writer took the lock while the call ran; the rest was not written. Call again.
//   - [ErrStale]: [Diff.Apply] found the segment changed since the diff. Nothing was written: compute the diff again.
//   - [ErrApplied]: a [Diff] is applied once.
//   - [ErrWriterRunning]: another writer holds the lock; call again when it ended (a dead one expires in a minute).
//   - [ErrEmptyInput]: the list has no valid id and would empty the segment: pass [WithAllowEmpty] if you mean it.
//   - [ErrPartial] and its companions: the connection broke part way; the same call again finishes the work.
//   - A segment too large for the store (the DynamoDB set layout keeps the members in one item of at most 400 KB) is
//     refused before anything is written; the error matches store.ErrRefused (package store). Use the keys layout
//     for a larger one.
//
// No error, log or [Report] names a member.
//
// # Cost
//
// [Writer.Set] and [Writer.Diff] read the whole segment and hold every distinct id of the store and of the list once,
// in one map (500,000 ids of 16 bytes take a few tens of MB); [Diff] also keeps the list. On the keys layout the
// read scans the database for the keys under the prefix, which on a large database takes a while: for a change use
// [Writer.Add] and [Writer.Remove], which touch only the ids you name, and keep a full Set for the rare full sync.
package segments
