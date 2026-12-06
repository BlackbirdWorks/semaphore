// Package kvstore holds the read logic that the Redis and Valkey adapters of the usage store share: bucket choice,
// zero-filled series, last use and the exact, rank-based paging of unused flags. The adapters only supply the few
// commands (see [Commands]) in the dialect of their client, so both kinds answer every query the same way.
package kvstore
