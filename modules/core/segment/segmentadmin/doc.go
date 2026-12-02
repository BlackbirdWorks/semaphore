// Package segmentadmin is the write side of the dynamic segments: the code that loads members into a Valkey or Redis
// store, the counterpart of the read side in valkeysegment and redissegment. It holds the [Store] port, the streaming
// import with its atomic swap, the small edits, the statistics of a segment and the Lua scripts that every store runs.
// It imports no client library: the implementations are the adapters redisadmin (go-redis) and valkeyadmin
// (valkey-go), which the application wires to a connection.
//
// A member is stored as [resolver.NormalizeID] returns it and under the key that [redisproto.DefaultKey] (or the
// key of the definition) names, which are the functions the relay uses for a lookup: the two sides cannot drift. No
// member id is ever put in an error or a report: only counts and line numbers are.
package segmentadmin
