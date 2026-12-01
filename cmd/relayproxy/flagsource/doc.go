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
//   - [Event.Present] lists every flag set file of the places that were listed. A file that is in a listed place and
//     not in it is gone.
//   - [Event.Incomplete] lists the places that could not be listed ([Scope]: a connection and a key prefix). The
//     consumer leaves their flag sets exactly as they are, and applies the other places. A start with no restored state
//     is ready after the first pass with no incomplete place.
//   - An event never holds a value of a flag, an API key or the text of a file in a message: [Event.Detail] is bounded
//     text about the problem, never content, and every text that comes from an object goes through [Shown] or [Label].
package flagsource
