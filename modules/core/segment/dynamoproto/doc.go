// Package dynamoproto is the table model of the dynamic segments that live in DynamoDB: the names of the attributes,
// the partition and sort keys of the member items and of the metadata item, the limits that DynamoDB puts on them,
// and the decoding of the metadata item. The relay provider (package dynamosegment) and the segment writer read and
// write one table, so both take their names from here and cannot drift. The package names no SDK type: an adapter
// turns an attribute value into the text that [Raw] holds.
//
// # The table
//
// One table for the segments of a connection (default name [DefaultTable]), with the string keys [AttrPK] (partition
// key) and [AttrSK] (sort key), and the time to live attribute [AttrTTL] (seconds).
//
//   - A member item: pk "s1#<segment>#g<generation>", sk "m#<member id>". The id is the one the relay looks up: the
//     writer stores it normalised (see resolver.NormalizeID), so a lookup is a read by the full primary key. The
//     segment name has only a-z, 0-9, "_" and "-", and the generation is digits, so no two (segment, generation, id)
//     make one key: the id is in the sort key whole, "#" included.
//   - The metadata item of a segment: pk "s1#<segment>", sk "meta". It is optional (a segment written by hand has
//     none) and holds [AttrVersion], [AttrUpdatedAt], [AttrMembers], [AttrMode], [AttrGen], [AttrPending] and the
//     lock of the writer, [AttrLockOwner] and [AttrLockExp].
//
// # Generations
//
// A generation is the partition that holds the members of a segment at one time. A full replacement writes the new
// members under the next generation, then switches [AttrGen] and raises [AttrVersion] in one conditional update of the
// metadata item: that is the one write and the one signal. The items of the old generation get [AttrTTL]
// [RetainGenerations] later, so a relay that still reads the old generation (it learns the new one at its next
// metadata read) finds its members. A change in place (a lookup segment, a small difference) writes into the current
// generation and raises [AttrVersion] at the end. Generation 0 is the generation of a segment with no metadata item
// and of a segment that was only ever changed in place.
//
// DynamoDB deletes an item whose [AttrTTL] passed late (up to days). Nothing relies on it for correctness: a lock is
// expired when [AttrLockExp] is before the time of the write that takes it, and the old generations are read only
// by a relay that did not yet see the switch. The TTL only collects garbage.
package dynamoproto
