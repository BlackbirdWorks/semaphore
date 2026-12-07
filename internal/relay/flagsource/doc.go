// Package flagsource is the contract between the side of the relay that knows where flag data lives (a change
// source) and the side that knows what the flag data means (the flag data consumer, package flagdata).
//
// A change source finds changes in a store and tells the consumer about them as plain data, through the port
// [Source]. It knows the store: listings, version markers, conditional reads, request limits, paging. It knows
// nothing about flag set names, API keys, generations or the engine.
//
// The consumer reacts to the events. It validates, applies the claim rules, keeps the last good version of each flag
// set file, and hands generations to the pipeline that builds and swaps the runtime. It knows nothing about stores,
// listings, ETags or polling. A change source can therefore be replaced (a notification based one, say) without a
// change in the consumer.
//
// The contract of a source:
//   - An [Event] carries the content: a flag set file arrives with the bytes of every flag file and segments file it
//     names, so the consumer never reads a store. Modification times are plain times that the store reported.
//   - Events of one object arrive in order. Delivery is at least once: an event is idempotent, the version marker of
//     the object tells a repeat.
//   - A source blocks on a full channel (under its context) and never drops an event.
//   - [KindPass] says that the source has a complete listing of every place it looks at. It is the only event after
//     which the consumer decides claims and builds a generation. A polling source sends one after each look; a push
//     source sends [KindSet], [KindUnreadable] and [KindGone] as notifications arrive, and a [KindPass] with the
//     complete list after its first full listing and then at an interval.
//   - A flag set file claims its name, its API keys and whether it is public by its own bytes. A source that read the
//     bytes of a flag set file sends them with [KindUnreadable] when a file that it names cannot be used: the file
//     keeps holding what it claims, and it blocks nothing. A flag set file whose own bytes could not be read for a
//     reason that a retry may fix (the network, a 5xx, a limit of requests, a read that changed under the reader) is
//     [KindUnreadable] with a [Reason.Transient] reason and no bytes when the consumer knows its claims already: the
//     consumer keeps them and the last good version, and the file affects itself alone. When the source never sent
//     its claims (a first read), the event has the same transient reason and no bytes, the consumer knows no claims
//     of the file, and nothing is incomplete: the other files of the place go on, and a key that this file would
//     claim goes to the next file that claims it. When the file can be read, "first wins" applies again, and the key
//     moves to it. One that could not be read for a reason that no retry fixes (gone, access denied, too large,
//     empty) is [KindUnreadable] with no bytes and a definitive reason: it claims nothing.
//   - [Event.Rank] says which source a flag set file belongs to: 0 for the flag set of the bootstrap file, then the
//     position of the source in the bootstrap file, counted from 1. A file that several sources contain belongs to the
//     earliest. The consumer gives a claim (an API key, a public flag key, a name) to the first file in the
//     order of the rank, then of the object key, always: the order comes from the trusted bootstrap file and the keys,
//     never from what a store holds or from who held the claim before. This follows GO Feature Flag: API keys are
//     unique, and a tie is broken by a fixed order. The claims are those of the files now: a last good version
//     supplies content under the current name and keys, never a claim against a file that claims it now. Only a
//     file whose flag set file does not parse now keeps its old claims, and only those that no file claims.
//   - [Event.Present] lists every flag set file of the places that were listed. A file that is in a listed place and
//     not in it is gone.
//   - [Event.Incomplete] lists the places that could not be listed ([Scope]: a connection and a key prefix). The
//     consumer leaves their flag sets exactly as they are, and applies the other places. A start with no restored state
//     is ready after the first pass with no incomplete place.
//   - An event never holds a value of a flag, an API key or the text of a file in a message: [Event.Detail] is bounded
//     text about the problem, never content, and every text that comes from an object goes through [Shown] or [Label].
package flagsource
