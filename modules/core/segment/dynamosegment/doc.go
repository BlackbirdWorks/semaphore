// Package dynamosegment is the [segment.Provider] for the dynamic segments that live in a DynamoDB table (the table
// model is in package dynamoproto). It answers membership lookups, serves the snapshot mode and reads the metadata of
// the segment writer.
//
// Lookup mode: a lookup is a read by the full primary key of the member item (partition "s1#<segment>#g<gen>", sort
// "m#<id>"). All the lookups of one call go out in ONE BatchGetItem (keys only projection): the one case with more than
// one request is a call with more than 100 distinct keys, which is split into chunks that run in parallel, and keys
// that the service leaves unprocessed, which are asked again at most twice at once; keys that are still unprocessed
// are Unknown, never NotMember. The reads are eventually consistent unless Options.ConsistentRead is set.
//
// The generation of a segment (the partition that holds its members) comes from its metadata item. The provider holds
// it: Init, RefreshMeta and the calls of Contains read it. A call of Contains adds the metadata keys of its segments to
// its own BatchGetItem when the held metadata is older than Options.MetaInterval, so a switch of the generation is seen
// within that interval and still costs no second request. A segment with no metadata item (written by hand) is in
// generation 0.
//
// Snapshot mode: Members is a Query of the current generation, keys only, paged, with consistent reads; Version is
// the token of the metadata item (the segment follows its writer), or the explicit version item of the definition.
//
// A failure returns a *[LookupError] that names the class and the counts only, never an id, a key, a table or an
// endpoint. The provider only reads: it needs dynamodb:BatchGetItem and dynamodb:Query on the table. It does not own
// the client: the connection factory does, so Shutdown closes nothing.
package dynamosegment
