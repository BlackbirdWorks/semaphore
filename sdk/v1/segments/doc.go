// Package segments writes the members of dynamic segments to the Valkey or Redis store that the relay reads them from.
// You give it the name of a segment and the members it must have; it reads what the store holds, compares, and
// changes only the difference.
//
//	writer, err := segments.New(valkeystore.New(client), []segments.Definition{
//		{Name: "beta-testers", Layout: segments.LayoutKeys, Mode: segments.ModeLookup},
//		{Name: "vip", Mode: segments.ModeSnapshot, VersionKey: "semaphore:segment:vip:version"},
//	})
//	report, err := writer.Set(ctx, "vip", []string{"ada", "grace"})
//
// # Parts
//
//   - [Writer] is the entry point: [Writer.Set], [Writer.Add], [Writer.Remove], [Writer.Bump] and [Writer.Stat].
//   - [Definition] says how a segment is stored, as the segments file of the relay does ([NewFromDocument] reads the
//     file itself).
//   - The store is an adapter that wraps a client that you own: package adapters/valkeystore (valkey-go). The writer
//     never closes the client. Give it a client with the OpenTelemetry instrumentation of your choice and every
//     command is a span.
//   - [ReadMeta] and [MetaKey] read the metadata that every change leaves (see [Meta]).
//
// # Mode decides what a change does
//
//   - lookup: the members are changed in place and the version key is never written, nor is the set replaced whole. A
//     relay asks the store for each lookup and keeps the answers in an LRU cache, so it sees a change when its entry
//     expires. The metadata (see [Meta]) is still written: it is the record of the writer.
//   - snapshot: the members are written, then one signal tells every relay to pull again: the version key when the
//     definition has one. A snapshot set whose changed share reaches [WithSwapShare] (half by default) is replaced
//     with an atomic swap, so no reader ever sees a half-written set.
//
// # Safety
//
//   - One writer of a segment at a time: a second one fails with [ErrWriterRunning].
//   - An empty member list is refused unless [WithAllowEmpty] is given.
//   - No member id is ever put in an error, a log or a [Report].
//
// # Memory
//
// A [Writer.Set] holds every distinct id of the store and of the list once, in one map (the ids of the store that
// are in the list are not held twice). A million ids of 16 bytes cost about 100 MB. A [Writer.Add] or
// [Writer.Remove] holds one pipeline of ids at a time.
package segments
