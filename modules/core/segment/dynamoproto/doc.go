// Package dynamoproto is the table model of the dynamic segments that live in DynamoDB: the names of the attributes,
// the partition and sort keys of the items, the limits that DynamoDB puts on them, and the decoding of the metadata
// item. The relay provider (package dynamosegment) and the segment writer read and write one table, so both take their
// names from here and cannot drift. The package names no SDK type: an adapter turns an attribute value into the text
// that [Raw] holds.
//
// # The table
//
// The segments live in the one table of the connection, the table of the flags: string keys [AttrPK] (partition key)
// and [AttrSK] (sort key). The flags use the partition keys "v1#<file>", the segments "s1#<segment>...", so the two
// never meet and the flag source, which reads only the partitions of its files, never sees a segment item. A segment
// item has no "upd" attribute: it is not in the sparse index "changed" of the flags.
//
// A segment name has only a-z, 0-9, "_" and "-", so the first "#" after "s1#" ends the name and nothing else can
// collide with it.
//
//   - Layout keys (the default of the lookup mode): one item for each member, the member in the partition key: pk
//     "s1#<segment>#<member id>", sk [SKMember] ("m"). A lookup is a read by the full primary key. The members spread
//     over the partitions of the table. The id is the one the relay looks up: the writer stores it normalised (see
//     resolver.NormalizeID). The relay never lists a keys segment; the writer does, through the sparse index
//     [IndexMembers] on the attributes [AttrSeg] and [AttrMID] that a member item carries (keys only projection). That
//     index is eventually consistent: a writer that diffs right after a write must tolerate its lag.
//   - Layout set: one item, pk "s1#<segment>", sk [SKSet], with the String Set [AttrIDs] that holds all the members.
//     A segment of the set layout is one item of at most [MaxItemBytes]: a larger set uses the keys layout. An empty
//     set does not exist (DynamoDB keeps no empty set): the item is absent.
//   - The metadata item of a segment, optional: pk "s1#<segment>", sk [SKMeta]. It holds [AttrVersion],
//     [AttrUpdatedAt], [AttrMembers], [AttrMode], [AttrLayout], [AttrPending] and the lock of the writer,
//     [AttrLockOwner] and [AttrLockExp] (a lock is expired when [AttrLockExp] is before the time of the write that
//     takes it, decided in the condition of that write; nothing relies on DynamoDB's TTL). The item of the
//     fingerprint of the writer is reserved at pk "s1#<segment>", sk [SKFingerprint], attribute [AttrFingerprint].
//
// # Changes
//
// The relay answers from what it reads. A keys segment is changed in place (put and delete of member items): a
// relay drops the cached answers of a segment when the metadata version of the segment changes (the writer raises it
// after a change), and a segment with no usable metadata, or a hand edit that raises nothing, waits for the cache
// entries to expire. A set segment is replaced by one write of its
// item, which is atomic. The snapshot mode serves the set layout; the writer raises [AttrVersion] in the metadata item
// after a change, which a snapshot segment without a version of its own follows.
package dynamoproto
