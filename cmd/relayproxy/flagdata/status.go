package flagdata

import (
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// Status is what the consumer knows. It holds no API key and no object content. It is a copy: it never changes.
type Status struct {
	// LastApplied is the time of the last pass whose result was handed to the pipeline; zero when there was none.
	LastApplied time.Time `json:"lastApplied,omitzero"`
	// LastErrorAt is the time of LastError; zero when the last pass was applied.
	LastErrorAt time.Time `json:"lastErrorAt,omitzero"`
	// ContentChecksum is the sha256 of the content of the generation without its number: relays that read the same
	// objects have the same one, whatever their generation numbers are.
	ContentChecksum string `json:"contentChecksum"`
	// LastError is why the last pass could not be applied; empty when it was. It names objects, never values.
	LastError string `json:"lastError,omitempty"`
	// Invalid lists the flag set files that are not usable now, at most 20, with the reason. A file that has a
	// previous version keeps serving it (KeptPrevious).
	Invalid []Problem `json:"invalid,omitempty"`
	// Generation is the generation of the content. It is the count of changes this relay saw, not comparable between
	// relays.
	Generation uint64 `json:"generation"`
	// Passes counts the passes of the source that the consumer applied, Failures the ones that could not be applied.
	Passes   uint64 `json:"passes"`
	Failures uint64 `json:"failures"`
	// Objects are the objects of the generation (the internal manifest): names, kinds, connections, keys, sizes and
	// checksums, never an API key or the content of an object. It is shared and never changed.
	Objects []controlplane.ManifestObject `json:"objects,omitempty"`
	// ObjectCount, FlagSets and Flags count what the last applied pass computed.
	ObjectCount int `json:"objectCount"`
	FlagSets    int `json:"flagSets"`
	Flags       int `json:"flags"`
	// Revision is the sequence number of the last content handed to the pipeline.
	Revision uint64 `json:"revision"`
	// PassesSeen counts the ends of pass that the consumer handled, applied or not.
	PassesSeen uint64 `json:"passesSeen"`
	// Ready tells that the first full pass was applied.
	Ready bool `json:"ready"`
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
