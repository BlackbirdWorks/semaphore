// Package mongostore is the flag source of a MongoDB database: a flag file is one collection, and the store answers
// with a virtual flag file that it builds from the documents of the collection (one flag for each document, the way
// GO Feature Flag stores them). It is the only package of the flag sources that imports the MongoDB driver.
//
// # Reads
//
// A collection is read incrementally only when the operator created the index semaphore_updated_at on {updatedAt: 1}.
// Without it the store behaves as before the feature: one find at every pass, the served bytes and ETag unchanged (a
// Date updatedAt stays in the definition). The question is put to the server by the delta statement itself: an
// aggregate with that index as its hint, which a server without the index refuses (code 2). After a refusal it is
// asked again once in a backstop interval, and when the state of the file was dropped.
//
// The delta statement is ONE aggregate: the documents with updatedAt at or after the sync mark less the overlap, and
// through $unionWith one count document with the distinct string flag names, the documents with a string flag, those
// of them without a Date updatedAt, and the clock of the server ($$NOW). The type of the flag is tested with an
// expression, so an array that holds a string is no name. On a replica set it runs under read concern snapshot, so
// both parts read one point in time; a standalone server refuses that (code 123), and the store reads with the default
// from then on, where the two parts are two scans that agree again within one pass.
//
// A count that disagrees with the held flags (a delete) reads the collection in full in the same pass; so does a
// document without a Date updatedAt, and two documents of one name (every pass, until fixed). A full read is made
// every backstop interval (ten minutes). The state is held in a [deltaset.Set] for each collection, and the other state of
// a file belongs to that set. The change stream only wakes the poll.
//
// # Limits
//
//   - The stamps must come from the clock of the server ($currentDate, $$NOW). A stamp older than the mark less the
//     overlap is seen only at the backstop; a full read that finds a changed document with such a stamp warns.
//   - A write in a transaction is stamped with the time of its start: one that commits later than the overlap is seen
//     only at the backstop. So is a document missed by a scan that lasted longer than the overlap.
//   - An updatedAt that is no BSON Date is no update time.
//   - The reads go to the primary (the URI may not ask otherwise). After a failover the new primary may hold less than
//     the old one acknowledged to a writer with a weak write concern; the full read at the backstop repairs it.
//   - An answer over the limits of the server (10334, 4031700, 292) is read in full.
//   - The server examines every document for the counts; the saving is the transfer and the parsing. An index with the
//     name on other keys is accepted by the server: the answers are right, only slow.
package mongostore
