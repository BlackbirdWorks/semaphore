package flagdata

import (
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// Status is what the consumer knows. It holds no API key and no object content. It is a copy: it never changes.
type Status struct {
	LastApplied     time.Time          `json:"lastApplied,omitzero"`
	LastErrorAt     time.Time          `json:"lastErrorAt,omitzero"`
	ContentChecksum string             `json:"contentChecksum"`
	LastError       string             `json:"lastError,omitempty"`
	Invalid         []Problem          `json:"invalid,omitempty"`
	Incomplete      []IncompleteSource `json:"incompleteSources,omitempty"`
	Waiting         []string           `json:"waitingFor,omitempty"`
	Objects         []flagspec.Object  `json:"objects,omitempty"`
	Passes          uint64             `json:"passes"`
	Failures        uint64             `json:"failures"`
	Generation      uint64             `json:"generation"`
	ObjectCount     int                `json:"objectCount"`
	FlagSets        int                `json:"flagSets"`
	Flags           int                `json:"flags"`
	Revision        uint64             `json:"revision"`
	PassesSeen      uint64             `json:"passesSeen"`
	Ready           bool               `json:"ready"`
	StartTimedOut   bool               `json:"startTimedOut,omitzero"`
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
	// KeptPrevious tells that the flag set still serves its last good version.
	KeptPrevious bool `json:"keptPrevious"`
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

// IncompleteSource is a place that the last pass could not list: its flag sets stay exactly as they were.
type IncompleteSource struct {
	// Source is the connection and prefix.
	Source string `json:"source"`
	// Reason is one of the reasons of the change source: unavailable, refused, unresolved.
	Reason string `json:"reason"`
	// Detail is bounded text about the failure.
	Detail string `json:"detail"`
}
