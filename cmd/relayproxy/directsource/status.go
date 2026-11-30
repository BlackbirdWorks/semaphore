package directsource

import (
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// Status is what the source knows about its rounds. It holds no API key and no object content.
type Status struct {
	// LastRound is the time of the last successful round; zero when there was none.
	LastRound time.Time `json:"lastRound,omitzero"`
	// LastErrorAt is the time of the failure of LastError; zero when the last round succeeded.
	LastErrorAt time.Time `json:"lastErrorAt,omitzero"`
	// ContentChecksum is the sha256 of the computed manifest without its generation: relays that read the same
	// objects have the same one, whatever their generation numbers are.
	ContentChecksum string `json:"contentChecksum"`
	// LastError is the reason of the last failed round; empty when the last round succeeded. It names objects,
	// never values.
	LastError string `json:"lastError,omitempty"`
	// Manifest is the manifest the last successful round computed: what a publisher would have written for the
	// same files. It holds names, keys, sizes and checksums, never an API key or the content of an object.
	Manifest *controlplane.Manifest `json:"manifest,omitempty"`
	// Invalid lists the flag set files that are not usable now, at most 20, with the reason. A file that has a
	// previous version keeps serving it (KeptPrevious).
	Invalid []Problem `json:"invalid,omitempty"`
	// Generation is the generation of the computed manifest. It is the count of changes this relay saw, not
	// comparable between relays.
	Generation uint64 `json:"generation"`
	// Rounds counts the rounds, Failures the failed ones.
	Rounds   uint64 `json:"rounds"`
	Failures uint64 `json:"failures"`
	// Objects, FlagSets and Flags count what the last successful round computed.
	Objects  int `json:"objects"`
	FlagSets int `json:"flagSets"`
	Flags    int `json:"flags"`
}

// Status returns the state at the end of the last round.
func (s *Source) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.stats
}

// Manifest returns the computed manifest and its content checksum; false before the first successful round.
func (s *Source) Manifest() (*controlplane.Manifest, string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.manifest == nil {
		return nil, "", false
	}

	copied := *s.manifest
	copied.Objects = append([]controlplane.ManifestObject(nil), s.manifest.Objects...)

	return &copied, s.sum, true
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
