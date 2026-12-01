// Package polling is the change source that polls a store: it lists the places that hold flag set files, reads the
// objects whose version marker moved, and delivers what it found as [flagsource.Event] values.
//
// A pass lists every source once (a page at a time), reads the flag set files and the flag files and segments files
// they name, and sends events: a changed flag set file with the bytes of everything it names, a vanished one, an
// unreadable one, and at the end of the pass a [flagsource.KindPass]. A pass that fails sends nothing and keeps what
// it read, so the next one does not read it again; a listing that a request limit refused resumes from the last page
// it got.
//
// The package knows the store: listings, version markers, conditional reads, the size and count limits, the request
// limit of a connection, one client for each connection. It knows nothing about flag set names, API keys, generations
// or the engine.
package polling
