// Package mongostore is the flag source of a MongoDB database: a flag file is one collection, and the store answers
// with a virtual flag file that it builds from the documents of the collection (one flag for each document, the way
// GO Feature Flag stores them). It is the only package of the flag sources that imports the MongoDB driver.
//
// # Reads
//
// A collection whose documents have no Date field updatedAt is read with one find at every pass. A collection where
// every document has one is read in full on the first pass and at every backstop interval (ten minutes), and
// otherwise with ONE aggregate: a $facet that answers the number of distinct flag names, the documents with
// updatedAt at or after the sync mark less the overlap, and the clock of the server ($$NOW), in one snapshot. The
// state is held in a [deltaset.Set] for each collection. A count that disagrees with the held flags (a delete)
// reads the collection in full in the same pass. The change stream only wakes the poll.
//
// Whether a collection has updatedAt is read from the documents of each full read: no probe command and no index is
// needed (a $facet cannot use one). A document without it, or with another type, is partial: every pass is a full
// read, with one warning.
//
// # Limits
//
//   - The reads go to the primary (the URI may not ask otherwise), so the answering node's clock and data are the
//     primary's. After a failover the new primary may hold less than the old one acknowledged to a writer with a
//     weak write concern; the full read at the backstop repairs it.
//   - A writer that changes a document without moving updatedAt is found at the next full read. The store warns
//     once and reads in full until a quiet backstop interval has passed.
//   - $facet answers one document, limited to 16 MiB: a delta over it is refused by the server and read in full.
//   - Two documents with one flag name: a full read uses the greater _id; a delta uses the later update time.
//   - The server scans the collection for each delta pass; the saving is the transfer and the parsing.
package mongostore
