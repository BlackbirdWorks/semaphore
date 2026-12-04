// Package segmentruntime serves the dynamic segments of the relay: the members of a segment live in a store and are
// read when a flag is evaluated or held in memory and refreshed off the request path.
//
// A [Cache] groups the definitions of one segments object by connection and binds them on first use, through the
// [Binder] that the relay gives the process. An [Env.NewView] hands a flag set its [View]: the segments it serves,
// each answered by the binding of its object, which every flag set and generation that uses the object shares.
// [RunVersions] polls the version keys of the lookup segments and refreshes the held sets of the snapshot segments,
// one pass for each connection, and [Bindings] reports what the bindings hold. [CheckDynamic] checks a document
// against the connections of the bootstrap file ([Stores]) before it is served.
//
// The package knows no flag, no flag set and no runtime: the flag runtime imports it, never the reverse.
package segmentruntime
