// Package dynamosegment is the [segment.Provider] for the dynamic segments that live in the DynamoDB table of a
// connection (the table model is in package dynamoproto). It answers membership lookups, serves the snapshot mode of
// the set layout, and reads the metadata of the segment writer.
//
// Layout keys (the default): one item for each member, the member in the partition key. A lookup is a read by the full
// primary key, keys only. Layout set: the members are one String Set in one item (at most 400 KB); a lookup reads that
// item and tests the set. All the lookups of one call, of any number of segments of both layouts, go out in ONE
// BatchGetItem; the one case with more than one request is a call with more than 100 distinct keys, which is split into
// chunks that run in parallel, and keys that the service leaves unprocessed (its 16 MB limit of a response, a
// throttle), which are asked again at most twice at once. Keys that are still unprocessed are Unknown, never
// NotMember. The reads are eventually consistent unless Options.ConsistentRead is set.
//
// A keys segment that has no member answers NotMember. A set segment that has no item does not exist (an empty set has
// no item), which Options.MissingKey turns into NotMember (the default) or Unknown, as for a set that does not exist in
// Valkey.
//
// Snapshot mode and the hold of a small set (the resolver holds a lookup set that fits its cache whole): Members is a
// Query of the one item of a set segment, Size the count of the writer in the metadata item or the count of the ids.
// The keys layout is neither listed nor held (as on Valkey); its Size says "too large to hold". Version is the token of
// the metadata item (the segment follows its writer), or the explicit version item of the definition.
//
// A failure returns a *[LookupError] that names the class and the counts only, never an id, a key, a table or an
// endpoint. The provider only reads: it needs dynamodb:BatchGetItem and dynamodb:Query on the table. It does not own
// the client: the connection factory does, so Shutdown closes nothing.
package dynamosegment
