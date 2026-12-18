// Package redisproto is what the segment providers for a store that speaks the Redis protocol share: the layout of a
// segment in the store (a set of members, or one key per member), the default keys, the options of a segment, the
// plan of the probes of Init, and the limits and error values of the snapshot reads (SSCAN and the version key). The
// failure classes and counters of a call are in package segmentcall.
//
// It names no client library. The providers redissegment (go-redis) and valkeysegment (valkey-go) keep only what
// depends on their client: the commands, the replies they decode and the errors of the client that they class as
// transport errors. The segment admin tools use the layout and the default keys from here, so that what they write is
// what the providers read.
package redisproto
