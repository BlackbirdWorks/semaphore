package flagdata

import (
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	// ProblemMissing is when the object of the file does not exist.
	ProblemMissing ProblemKind = "missing"
	// ProblemUnreadable is a store that could not give the object (the network, a limit, a refusal).
	ProblemUnreadable ProblemKind = "unreadable"
	// ProblemOversized is when the object is over its size limit.
	ProblemOversized ProblemKind = "oversized"
	// ProblemEmpty is when the object has no content.
	ProblemEmpty ProblemKind = "empty"
	// ProblemUnresolved is what the file names (a connection, a key, a prefix) not resolving.
	ProblemUnresolved ProblemKind = "unresolved"
	// ProblemInvalid is when the content does not parse or does not validate.
	ProblemInvalid ProblemKind = "invalid"
	// ProblemInvalidKeys is a flag set file with invalid, missing or conflicting apiKeys or public settings.
	ProblemInvalidKeys ProblemKind = "invalid-keys"
	// ProblemLost is a name, an API key or a public flag key that another file claims.
	ProblemLost ProblemKind = "lost"
)

// Status is what the consumer knows. It holds no API key and no object content. It is a copy: it never changes.
type Status struct {
	// SetFiles are the flag set files that a source lists, by the name of the document that holds them in the
	// flag data (see flagruntime.FlagSetStatus). It is never published.
	SetFiles        map[string]flagsource.Ref `json:"-"`
	LastApplied     time.Time                 `json:"lastApplied,omitzero"`
	LastErrorAt     time.Time                 `json:"lastErrorAt,omitzero"`
	ContentChecksum string                    `json:"contentChecksum"`
	LastError       string                    `json:"lastError,omitempty"`
	Invalid         []Problem                 `json:"invalid,omitempty"`
	Incomplete      []IncompleteSource        `json:"incompleteSources,omitempty"`
	Waiting         []string                  `json:"waitingFor,omitempty"`
	// Unread are the sources that were never read and have reported a failure (a listing that failed, or no flag set
	// file of the place could be read), with the cause. A source that only waits for its first look is not in it. The
	// relay is not ready while there is one.
	Unread        []IncompleteSource `json:"unreadSources,omitempty"`
	Objects       []flagspec.Object  `json:"objects,omitempty"`
	Passes        uint64             `json:"passes"`
	Failures      uint64             `json:"failures"`
	Generation    uint64             `json:"generation"`
	ObjectCount   int                `json:"objectCount"`
	FlagSets      int                `json:"flagSets"`
	Flags         int                `json:"flags"`
	InvalidCount  int                `json:"invalidCount,omitzero"`
	Revision      uint64             `json:"revision"`
	PassesSeen    uint64             `json:"passesSeen"`
	Ready         bool               `json:"ready"`
	StartTimedOut bool               `json:"startTimedOut,omitzero"`
	// Unconfirmed counts the flag sets of a restored state that no source has confirmed yet: they are served as they
	// were saved, and go when their place is listed without them.
	Unconfirmed int `json:"restoredUnconfirmed,omitzero"`
	// ClaimMoves counts the names, API keys and public flag keys that moved from the file of a later source to the file
	// of an earlier one while the first pull was open.
	ClaimMoves uint64 `json:"startClaimMoves,omitzero"`
}

// Problem is a flag set file that cannot be served as it is now.
type Problem struct {
	// File is the connection and key of the flag set file.
	File string `json:"file"`
	// Reason names what is wrong, never a value or an API key.
	Reason string `json:"reason"`
	// Kind is the cause of the problem. The log keys what it told on the file and the kind; the status document does
	// not show it.
	Kind ProblemKind `json:"-"`
	// KeptPrevious tells that the flag set still serves its last good version.
	KeptPrevious bool `json:"keptPrevious"`

	// child is true for a file that a flag set file names (its File is the label of the set, then the file): its
	// fallback is that of the file, the other files of the set are served.
	child bool
	// bytesRead is true for a problem of a flag set file that was read: the file named something that is not there.
	bytesRead bool
}

// ProblemKind is the cause of a [Problem], in a closed set: the wording of a reason may change while the cause stays.
type ProblemKind string

// IncompleteSource is a place that the last pass could not list: its flag sets stay exactly as they were.
type IncompleteSource struct {
	// Source is the connection and prefix.
	Source string `json:"source"`
	// Reason is one of the reasons of the change source: unavailable, refused, unresolved.
	Reason string `json:"reason"`
	// Detail is bounded text about the failure.
	Detail string `json:"detail"`
}

// StartError is the cause of a start that failed: the start deadline passed while flag sources had never been read.
// The text names the sources and the reason of each failure, never a secret.
type StartError struct {
	// Sources are the places that were never read.
	Sources []string
	// Details are the failures of the last pass.
	Details []IncompleteSource
}

// settles says whether a missing object may be one that a tool has not written yet: a flag file of a flag set file
// that is there. The log waits for a second complete pass before it tells such a problem.
func (p *Problem) settles() bool { return p.child || p.bytesRead }

// kindOfReason maps the reason of an unreadable event to the kind of problem.
func kindOfReason(reason flagsource.Reason) ProblemKind {
	switch reason {
	case flagsource.ReasonNotFound:
		return ProblemMissing
	case flagsource.ReasonTooLarge:
		return ProblemOversized
	case flagsource.ReasonEmpty:
		return ProblemEmpty
	case flagsource.ReasonUnresolved:
		return ProblemUnresolved
	case flagsource.ReasonUnstable, flagsource.ReasonRefused, flagsource.ReasonUnavailable, flagsource.ReasonOverBudget,
		flagsource.ReasonTimeout:
		// a read that did not work: the kind that follows the switch
	}

	return ProblemUnreadable
}

// Status returns the state at the end of the last pass. It never blocks the goroutine of the consumer for long.
func (c *Consumer) Status() Status {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.stats
}

// Ready returns a channel that is closed when the first pull is complete: every source reported once (listed, or
// failed), the start bound passed, or a restored state was seeded.
func (c *Consumer) Ready() <-chan struct{} { return c.ready }

// Error implements error.
func (e *StartError) Error() string {
	var out strings.Builder

	_, _ = out.WriteString("the start timeout is over and a flag source was never read: ")
	_, _ = out.WriteString(strings.Join(e.Sources, ", "))

	for _, inc := range e.Details {
		_, _ = out.WriteString("; " + inc.Source + ": " + inc.Reason + ": " + inc.Detail)
	}

	return out.String()
}
