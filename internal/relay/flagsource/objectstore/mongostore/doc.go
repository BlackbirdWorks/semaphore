// Package mongostore is the flag source of a MongoDB database: a flag file is one collection, and the store answers
// with a virtual flag file that it builds from the documents of the collection (one flag for each document, the way
// GO Feature Flag stores them). It is the only package of the flag sources that imports the MongoDB driver.
//
// # Reads
//
// A collection is read incrementally only when the operator created the index semaphore_updated_at on
// {updatedAt: 1, flag: 1}. Without it the store behaves as before the feature: one find at every pass, the served
// bytes and ETag unchanged (a Date updatedAt stays in the definition). The question is put to the server by the delta
// statement itself: an aggregate with that index as its hint, which a server without the index refuses (code 2, with
// the message "hint provided does not correspond to an existing index"; any other code 2 is a refusal of the statement
// and is not taken for a missing index). That refused aggregate is the one extra command of such a collection.
//
// The rule of the question depends on what the failure says about the index.
//
//   - The server's answers about the index (no index, no right to aggregate on a file not known to be opted in, a
//     refused statement) end the question: one statement at first use (and when the state of the file was dropped),
//     then at most one in a backstop interval; the plain find serves every pass meanwhile.
//   - Any other failure (a network error, a server that is not the primary, another server error) says nothing about
//     the index. A file of unknown mode stays unknown and is served by the plain find in the shape of a file that did
//     not opt in (the Date updatedAt kept: the only safe answer before the mode is known); the next pass asks again.
//     After 3 failures in a row the file is asked once in a backstop interval. The first answer sets the mode, so a
//     transient first failure changes the ETag once, when the mode becomes known. Nothing is logged for a file whose
//     mode is unknown.
//   - A file known to be opted in keeps its mode when its statement fails (the same errors, and a refused
//     permission): the plain find serves that pass in the opted-in shape and the next pass asks again. One failure
//     followed by an answer logs nothing. From the second failure in a row: one WARN (the class of the error only,
//     never the text of the driver) and the cause statementFailing in Stats and /info. After 3 in a row: one statement
//     in a backstop interval. The first answer ends it with one INFO and no cause. A dropped index ends it with the
//     WARN of the dropped index.
//   - A refusal of the statement that is no missing index is one ERROR on the change of state and the cause
//     statementRefused in Stats and /info, until the server accepts the statement (one INFO).
//   - A size refusal (10334, 4031700, 292, 146) is no failure: the pass reads in full, the mode is kept, and the probe
//     follows the statement in the same pass.
//
// The delta statement is ONE aggregate. Its hinted pipeline makes one count document with the distinct string flag
// names, the documents with a string flag, those of them without a Date updatedAt, and the clock of the server
// ($$NOW); two $group stages count the names (no accumulator holds them all: an $addToSet fails at about a million
// flags). It reads only flag and updatedAt, so the compound index answers it from its keys: each pass reads the N index
// keys of the collection and no document (measured on MongoDB 9 with 5,000 documents, 10 changed: 5,010 keys examined,
// 10 documents examined, all of them by the changed branch). A $unionWith adds the documents with updatedAt at or
// after the sync mark less the overlap (a hint does not reach a sub-pipeline: the planner takes the index for the
// range). The type of the flag is tested with an expression, so an array that holds a string is no name. On a replica
// set it runs under read concern snapshot, so both parts read one point in time; a standalone server refuses that
// (code 123), and the store reads with the default from then on, where the two parts are two scans that agree again
// within one pass (a torn pair costs a full read).
//
// A count that disagrees with the held flags (a delete) reads the collection in full in the same pass; so does a
// document without a Date updatedAt, and two documents of one name (every pass, until fixed). A full read is made
// every backstop interval (ten minutes). The state is held in a [deltaset.Set] for each collection, and the other
// state of a file belongs to that set. The change stream only wakes the poll.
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
//   - An answer over the limits of the server (10334, 4031700, 292, 146) is read in full.
//   - An index of that name on other keys is accepted by the server: the answers are right, only slow (the counts then
//     read every document). An array in flag makes the index multikey, which costs the covering, not the answer.
//   - Stats (and /info) list a file that has the index, with the Cause when it is read in full at every pass.
package mongostore
