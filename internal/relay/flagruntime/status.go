package flagruntime

import (
	"slices"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// Status is the immutable status tree of one [Runtime]. It never contains an API key or an admin key.
type Status struct {
	// FlagSets are the flag sets by name, including those that have no runtime entry (an invalid entry with
	// nothing to fall back on is reported with state pending).
	FlagSets map[string]*FlagSetStatus `json:"flagSets"`
	// Objects are the source objects (flags and flag-set documents) by name.
	Objects map[string]*ObjectStatus `json:"objects"`
	// LastRejected is the last candidate that was rejected, kept until a later rejection replaces it. A rejected
	// round stores nothing, so it shows here only after the next swap; the result of the last round, rejected or
	// not, is read from [Engine.Result].
	LastRejected *Reload `json:"lastRejected,omitzero"`
	// Entries are the problems of the entries of the flag-set documents, in document order.
	Entries []EntryProblem `json:"entries"`
	// Withdrawn lists the flag sets removed by the publisher, oldest first, up to the cap of the builder. A
	// withdrawn flag set is not in FlagSets and its keys are not routed.
	Withdrawn []WithdrawnSet `json:"withdrawn"`
	// PendingRestart names the bootstrap settings that changed but need a restart; the values are never listed.
	PendingRestart []string `json:"pendingRestart"`
	// Public says which flag sets serve the requests without a key.
	Public *PublicStatus `json:"public"`
	// LastReload is the round that produced this runtime.
	LastReload Reload `json:"lastReload"`
	// DisabledAdminKeys is the number of admin keys that are not accepted because a flag set publishes the same
	// key (never the keys themselves).
	DisabledAdminKeys int `json:"disabledAdminKeys"`
	// Generation is the manifest generation.
	Generation uint64 `json:"generation"`
	// Snapshot is the snapshot number.
	Snapshot uint64 `json:"snapshot"`
}

// WithdrawnSet is a flag set that a publisher removed, with the generation that removed it. Keys are never listed.
type WithdrawnSet struct {
	Name       string `json:"name"`
	Generation uint64 `json:"generation"`
}

// FlagSetStatus is the status of one flag set.
type FlagSetStatus struct { //nolint:govet // fieldalignment: the field order is the order of the JSON
	// Name is the name of the flag set.
	Name string `json:"name"`
	// State is the state of the flag set.
	State SetState `json:"state"`
	// Sources are the names of its source objects, in order.
	Sources []string `json:"sources"`
	// Problems are the reported problems of this flag set.
	Problems []Problem `json:"problems"`
	// Flags is the number of flags served.
	Flags int `json:"flags"`
	// APIKeys is the number of API keys of the flag set.
	APIKeys int `json:"apiKeys"`
	// Rejected is the number of rejected flags in its sources.
	Rejected int `json:"rejected"`
	// Segments counts the segments of the flag set (nil when it has none).
	Segments *SegmentCounts `json:"segments,omitzero"`
	// Doc is the name of the flag set document (the flag set file) that defines the flag set; never published.
	Doc string `json:"-"`
}

// DocsOf returns the names of the flag set documents that define the flag set: one for a named flag set, those of
// every flag set that serves without a key for [PublicName]. A name that is not a flag set has none.
func (s *Status) DocsOf(name string) []string {
	if s == nil {
		return nil
	}

	if name != PublicName {
		if set, ok := s.FlagSets[name]; ok && set.Doc != "" {
			return []string{set.Doc}
		}

		return nil
	}

	if s.Public == nil {
		return nil
	}

	docs := make([]string, 0, len(s.Public.Sets))

	for _, member := range s.Public.Sets {
		if set, ok := s.FlagSets[member]; ok && set.Doc != "" && !slices.Contains(docs, set.Doc) {
			docs = append(docs, set.Doc)
		}
	}

	return docs
}

// Problem is one reported problem of a flag set. Subject is a source name or empty.
type Problem struct {
	Code    flagspec.Code `json:"code"`
	Subject string        `json:"subject,omitempty"`
	Reason  string        `json:"reason"`
}

// EntryProblem is a problem of one entry of a flag-set document.
type EntryProblem struct {
	// Object is the name of the document object.
	Object string `json:"object"`
	// Name is the flag set name (may be empty or invalid).
	Name string `json:"name"`
	// Reason says what is wrong; it never contains an API key.
	Reason string `json:"reason"`
	// Code is the stable reason.
	Code flagspec.Code `json:"code"`
	// Index is the position in the document.
	Index int `json:"index"`
}
