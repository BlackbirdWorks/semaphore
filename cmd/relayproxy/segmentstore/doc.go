// Package segmentstore owns the stores of the dynamic segments of the relay: the connections of the bootstrap file
// that can serve segments, how and when each is dialled, and what the segments see while one is down. It is core: it
// knows no client library and no kind of store by name.
//
// A kind of store is a [Kind], an adapter in its own package (`redisdial`, `valkeydial`); the relay passes the kinds
// it serves in [Options.Kinds]. A kind states the [segment.StoreCapabilities] of its provider package, and a [Plan]
// for each connection: its dialer and its bounds. This package holds what all kinds share: the table of connections,
// the lookup by name, one client for each connection, the dial loop, the states, the logs and the shutdown.
//
// Nothing is opened until a generation binds a connection.
package segmentstore
