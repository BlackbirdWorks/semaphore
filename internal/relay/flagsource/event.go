package flagsource

import (
	"strings"
	"time"
)

// Ref names one object of a store: a connection of the bootstrap file and a key in it.
type Ref struct {
	Connection string
	Key        string
}

// String is "connection/key", how logs and messages name an object.
func (r Ref) String() string {
	if r.Connection == BootstrapConnection {
		return "the flags section of the bootstrap file"
	}

	return r.Connection + "/" + r.Key
}

// BootstrapConnection is the connection of the Ref of the flag set that the bootstrap file defines itself (the `flags`
// section): it is no object of a store, so a source sends it without reading anything for the flag set itself.
const BootstrapConnection = "$bootstrap"

// DefaultFlagSetName is the name of the flag set that the `flags` section of the bootstrap file defines. A flag
// set file
// may not take it.
const DefaultFlagSetName = "default"

// BootstrapRef is the Ref of the flag set of the `flags` section.
func BootstrapRef() Ref { return Ref{Connection: BootstrapConnection, Key: "flags"} }

// FileKind says what a flag set file names an object as.
type FileKind string

// The kinds of the files a flag set file names.
const (
	// FileFlags is a flag file.
	FileFlags FileKind = "flags"
	// FileSegments is a segments file.
	FileSegments FileKind = "segments"
)

// File is one flag file or segments file with its content.
type File struct {
	// Modified is the modification time that the store reports for the object; zero when it does not say. It is the
	// same for every reader of the store.
	Modified time.Time
	// Ref is where the file is.
	Ref Ref
	// Kind is [FileFlags] or [FileSegments].
	Kind FileKind
	// Marker is the version marker of the object: equal markers of the same object mean equal content.
	Marker string
	// Bytes is the content of the file. The consumer treats it as immutable, and so must the source after it sent it.
	Bytes []byte
}

// Kind is the kind of an [Event].
type Kind uint8

// The kinds of event.
const (
	// KindSet: a flag set file is as in the event now. Set, Marker, Bytes and Files are set.
	KindSet Kind = iota + 1
	// KindGone: the flag set file does not exist any more. Set is set.
	KindGone
	// KindUnreadable: the flag set file could not be used. Set, Reason and Detail are set. The consumer keeps the last
	// good version of the flag set file. When the bytes of the flag set file itself were read and the problem is one of
	// the files it names (missing, unreadable, invalid, a connection that is down, a prefix that cannot be listed),
	// Bytes holds them: the file then claims its name and API keys, whatever happens to the files it names. Without
	// Bytes and with a definitive reason (the file is gone from the store, refused, too large, empty) it claims nothing;
	// with a reason that is [Reason.Transient] the claims that the consumer knows of the file stay.
	KindUnreadable
	// KindPass: the source finished a full pass. Pass and Present are set.
	KindPass
)

// Reason says in a closed set why a flag set file could not be read or resolved.
type Reason string

// The reasons of a [KindUnreadable] event.
const (
	// ReasonNotFound: the object does not exist (a flag file that the flag set file names, for example).
	ReasonNotFound Reason = "not-found"
	// ReasonTooLarge: the object is over its size limit.
	ReasonTooLarge Reason = "too-large"
	// ReasonEmpty: the object has no content.
	ReasonEmpty Reason = "empty"
	// ReasonUnstable: the object changed while it was read.
	ReasonUnstable Reason = "unstable"
	// ReasonRefused: the store refuses the object or the listing, and a retry will not help.
	ReasonRefused Reason = "refused"
	// ReasonUnavailable: the store could not answer now (the network, a limit of requests).
	ReasonUnavailable Reason = "unavailable"
	// ReasonUnresolved: what the flag set file names cannot be resolved (an unknown connection, a bad key, a prefix
	// with too many files).
	ReasonUnresolved Reason = "unresolved"
	// ReasonOverBudget: a source passed its budget of objects or bytes in the pass.
	ReasonOverBudget Reason = "over-budget"
	// ReasonTimeout: the read of the object reached its time bound; the last good version of the object stays.
	ReasonTimeout Reason = "timeout"
)

// Transient tells that a retry may fix the problem: the store could not answer now, or the object changed under the
// reader. The other reasons are definitive.
func (r Reason) Transient() bool {
	return r == ReasonUnavailable || r == ReasonUnstable || r == ReasonTimeout
}

// Event is a change that a source tells the consumer. It is plain data. Which fields are set depends on Kind.
type Event struct {
	// Modified is the modification time that the store reports for the flag set file ([KindSet]); zero when it does
	// not say.
	Modified time.Time
	// Detail is bounded text about a problem, for the log and the status. It never holds the content of an object.
	Detail string
	// Reason is the typed reason of [KindUnreadable].
	Reason Reason
	// Marker is the version marker of the flag set file ([KindSet]).
	Marker string
	// Set is the flag set file ([KindSet], [KindGone], [KindUnreadable]).
	Set Ref
	// Bytes is the content of the flag set file ([KindSet]); for [KindUnreadable], the content of the flag set file when
	// it was read and the problem is one of the files it names.
	Bytes []byte
	// Files are the flag files and segments files the flag set file names, with their content ([KindSet]). A flag set
	// file that cannot be decoded has none: the consumer reports the problem it finds.
	Files []File
	// Failed lists the files that the flag set file names and the pass could not read ([KindSet]); the flag set file is
	// sent with the files that could be read. When none could be read the event is [KindUnreadable].
	Failed []FileFailure
	// Present lists every flag set file the source found in the places of the pass that it completed ([KindPass]),
	// unreadable ones included. A flag set file that is not in it, and is in no place of Incomplete, is gone.
	Present []Ref
	// Incomplete lists the places of the pass that the source could not list ([KindPass]). The consumer leaves the
	// flag set files of such a place exactly as they are: they are not gone, no claim of them is released and their last
	// good version stays.
	Incomplete []Incomplete
	// Waiting lists the places of the pass whose first look has not ended: they have reported nothing yet, neither a
	// listing nor a failure ([KindPass]). A place that is in Waiting is in Incomplete too. A place that failed its first
	// look is in Incomplete only: it has reported.
	Waiting []Scope
	// Ignored lists some keys of the pass that are not flag set files, at most [MaxIgnored] ([KindPass]).
	Ignored []string
	// IgnoredCount is the number of keys that were ignored ([KindPass]).
	IgnoredCount int
	// Rank is the precedence of the source the flag set file belongs to ([KindSet], [KindUnreadable]): 0 for the flag set
	// of the bootstrap file, then 1 for the first source of flagSets.sources, 2 for the second, and so on. A file found
	// under several sources belongs to the earliest. The consumer decides a claim between files of different ranks by it:
	// the lower rank wins, always. It comes from the trusted bootstrap file and never from the content of a store.
	Rank int
	// Kind says what happened.
	Kind Kind
}

// Scope is a place a source looks at: the flag set files of a connection whose key starts with Prefix, or the one flag
// set file that Key names (a connection that cannot be listed, such as an http one).
type Scope struct {
	// Connection is the connection of the bootstrap file.
	Connection string
	// Prefix is the key prefix, empty for the whole connection. A prefix ends with a slash. It is empty when Key is set.
	Prefix string
	// Key is the key of the one flag set file of the place; empty for a place that is listed.
	Key string
}

// Contains tells whether the flag set file is in the place.
func (s Scope) Contains(ref Ref) bool {
	if s.Key != "" {
		return ref.Connection == s.Connection && ref.Key == s.Key
	}

	return ref.Connection == s.Connection && strings.HasPrefix(ref.Key, s.Prefix)
}

// Overlaps tells whether the two places can hold the same flag set file. Two named keys overlap when they are the same
// key; a named key and a listed place overlap when the place [Scope.Contains] the key; two listed places overlap when
// one prefix starts with the other (a prefix ends with a slash, so the comparison is at a path boundary).
func (s Scope) Overlaps(other Scope) bool {
	if s.Connection != other.Connection {
		return false
	}

	switch {
	case s.Key != "" && other.Key != "":
		return s.Key == other.Key
	case s.Key != "":
		return other.Contains(Ref{Connection: s.Connection, Key: s.Key})
	case other.Key != "":
		return s.Contains(Ref{Connection: other.Connection, Key: other.Key})
	}

	return strings.HasPrefix(s.Prefix, other.Prefix) || strings.HasPrefix(other.Prefix, s.Prefix)
}

// String is how a message names the place.
func (s Scope) String() string { return Label(s.Connection + "/" + s.Prefix + s.Key) }

// Incomplete is a place of a pass that could not be listed.
type Incomplete struct {
	// Detail is bounded text about the failure, never content.
	Detail string
	// Scope is the place.
	Scope Scope
	// Reason says why in the closed set of [Reason].
	Reason Reason
}

// MaxIgnored is the number of keys that [Event.Ignored] lists.
const MaxIgnored = 20
