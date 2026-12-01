// Package flagdata is the consumer side of the change source seam (see package flagsource): it reacts to the events
// of a change source and turns them into generations of flag data for the pipeline that builds and swaps the runtime.
//
// One goroutine ([Consumer.Run]) owns all the state. For each flag set file it keeps the version that the latest event
// described and the last good version. It validates what an event carries with the code that validates flag files and
// flag set documents, applies the claim rules (a flag set name, an API key and a public flag key belong to the file
// that comes first: the earlier source, then the smaller object key), and at the end of a pass coalesces what changed
// into the next generation. Unchanged content never raises the generation; generations only go up.
//
// The consumer knows nothing about stores, listings, ETags or polling: its whole input is events, so a source can be
// swapped for another one, and the consumer can be tested with a fake source.
//
// The manifest of a generation (the objects with names, sizes and checksums) is an internal form: it is how the
// objects of a generation are named for the engine, and it is never read from or written to a store.
package flagdata
