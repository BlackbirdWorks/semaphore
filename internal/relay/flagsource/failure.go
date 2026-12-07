package flagsource

// FileFailure is a flag file or segments file that a flag set file names and that the pass could not read, while
// others of the same flag set file could be read ([KindSet]). The consumer keeps serving the last good content of that
// file.
type FileFailure struct {
	// Detail is bounded text about the problem, never content.
	Detail string
	// Reason says why in the closed set of [Reason].
	Reason Reason
	// Ref is where the file is.
	Ref Ref
	// Kind is [FileFlags] or [FileSegments].
	Kind FileKind
	// Position is the place of the file among the files that the flag set file names, in the order that decides which
	// definition wins: the readable files of [Event.Files] fill the other places in order.
	Position int
}
