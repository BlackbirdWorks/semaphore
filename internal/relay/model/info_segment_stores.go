package model

import (
	"time"
)

// SegmentStoreInfo is the state of one connection that can serve dynamic segments: idle (no segment uses it),
// connecting, connected or error (the last dial failed; it is dialled again until it works).
type SegmentStoreInfo struct {
	// Accelerator is the state of the cache in front of the store (DAX); left out for a connection that has none.
	Accelerator *SegmentAcceleratorInfo `json:"accelerator,omitempty"`
	Name        string                  `json:"name"`
	Kind        string                  `json:"kind"`
	State       string                  `json:"state"`
}

// SegmentAcceleratorInfo is the state of the DAX client of a connection. State is idle (no request yet), connecting
// (the client is still being built), ok or failing. It holds counts, classes and times only: never an endpoint or an
// error text.
type SegmentAcceleratorInfo struct {
	// LastFailureAt is when the last failure happened, in UTC; left out when none did.
	LastFailureAt time.Time `json:"lastFailureAt,omitzero"`
	// Failures counts the failed calls by class.
	Failures map[string]uint64 `json:"failures,omitempty"`
	State    string            `json:"state"`
	// LastFailure is the class of the last failure, kept after a recovery.
	LastFailure string `json:"lastFailure,omitempty"`
	// Requests counts the requests sent to the cluster.
	Requests uint64 `json:"requests"`
	// BypassedLookups counts the lookups that read the table although DAX is configured.
	BypassedLookups uint64 `json:"bypassedLookups"`
}
