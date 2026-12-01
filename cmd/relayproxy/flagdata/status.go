package flagdata

import (
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// Status is what the consumer knows. It holds no API key and no object content. It is a copy: it never changes.
type Status struct {
	LastApplied     time.Time                     `json:"lastApplied,omitzero"`
	LastErrorAt     time.Time                     `json:"lastErrorAt,omitzero"`
	ContentChecksum string                        `json:"contentChecksum"`
	LastError       string                        `json:"lastError,omitempty"`
	Invalid         []Problem                     `json:"invalid,omitempty"`
	Contested       []Contest                     `json:"contested,omitempty"`
	Incomplete      []IncompleteSource            `json:"incompleteSources,omitempty"`
	Waiting         []string                      `json:"waitingFor,omitempty"`
	Objects         []controlplane.ManifestObject `json:"objects,omitempty"`
	Passes          uint64                        `json:"passes"`
	Failures        uint64                        `json:"failures"`
	Generation      uint64                        `json:"generation"`
	ObjectCount     int                           `json:"objectCount"`
	FlagSets        int                           `json:"flagSets"`
	Flags           int                           `json:"flags"`
	Revision        uint64                        `json:"revision"`
	PassesSeen      uint64                        `json:"passesSeen"`
	Ready           bool                          `json:"ready"`
	StartTimedOut   bool                          `json:"startTimedOut,omitempty"`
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

// Ready returns a channel that is closed when the first full pass was applied.
func (c *Consumer) Ready() <-chan struct{} { return c.ready }

// Contest is a name, an API key or a public flag key that several flag set files of one source claim and no file served
// before: none of them is served for it, until the claim is removed from all but one. A claim between files of different
// sources is no contest: the earlier source wins, and the file of the later source is invalid. The status shows a
// contest, and so does a log line at level ERROR.
type Contest struct {
	// Claim is what is claimed: the name, or the hash of the API key (never the key).
	Claim string `json:"claim"`
	// Reason says that none of the files held the claim before.
	Reason string `json:"reason"`
	// Files are the flag set files that claim it.
	Files []string `json:"files"`
}

// IncompleteSource is a place that the last pass could not list: its flag sets stay exactly as they were.
type IncompleteSource struct {
	// Source is the connection and prefix.
	Source string `json:"source"`
	// Reason is one of the reasons of the change source: unavailable, refused, unresolved.
	Reason string `json:"reason"`
	// Detail is bounded text about the failure.
	Detail string `json:"detail"`
}
