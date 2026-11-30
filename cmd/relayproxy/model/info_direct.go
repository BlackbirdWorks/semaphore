package model

import "time"

// DirectInfo is the state of the direct way: the relay reads flag set files and computes its manifest.
type DirectInfo struct {
	// LastRound is the time of the last successful round; absent before one.
	LastRound *time.Time `json:"lastRound,omitempty"`
	// LastErrorAt is the time of LastError.
	LastErrorAt *time.Time `json:"lastErrorAt,omitempty"`
	// ContentChecksum is the sha256 of the computed manifest without its generation: the same on relays that read
	// the same files, whatever their generation numbers are.
	ContentChecksum string `json:"contentChecksum"`
	// LastError is why the last round failed; empty when it succeeded.
	LastError string `json:"lastError,omitempty"`
	// Manifest lists the objects of the computed manifest.
	Manifest []DirectObjectInfo `json:"manifest"`
	// Invalid lists the flag set files that cannot be served as they are.
	Invalid []DirectInvalidInfo `json:"invalid"`
	// Generation is the computed generation of this relay, not comparable between relays.
	Generation uint64 `json:"generation"`
	// Rounds and Failures count the rounds and the failed ones.
	Rounds   uint64 `json:"rounds"`
	Failures uint64 `json:"failures"`
	// FlagSets and Flags count what the last successful round computed.
	FlagSets int `json:"flagSets"`
	Flags    int `json:"flags"`
}

// RequestLimitInfo is the request limit of one connection.
type RequestLimitInfo struct {
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// MaxPerSecond is the limit of maxRequestsPerSecond.
	MaxPerSecond int `json:"maxPerSecond"`
	// Refused counts the requests that were not made because the limit was reached.
	Refused uint64 `json:"refused"`
}

// DirectObjectInfo is one object of the computed manifest.
type DirectObjectInfo struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Connection string `json:"connection"`
	Key        string `json:"key"`
	Checksum   string `json:"checksum"`
	Size       int64  `json:"size"`
}

// DirectInvalidInfo is a flag set file that cannot be served as it is.
type DirectInvalidInfo struct {
	File   string `json:"file"`
	Reason string `json:"reason"`
	// KeptPrevious tells that the flag set serves its last good version.
	KeptPrevious bool `json:"keptPrevious"`
}
