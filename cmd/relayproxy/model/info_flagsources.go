package model

import "time"

// FlagSourceInfo is the state of the flag sources: the relay reads flag set files and computes what it serves.
type FlagSourceInfo struct {
	// LastPass is the time of the last successful pass; absent before one.
	LastPass *time.Time `json:"lastPass,omitempty"`
	// LastErrorAt is the time of LastError.
	LastErrorAt *time.Time `json:"lastErrorAt,omitempty"`
	// ContentChecksum is the sha256 of the computed content without its generation: the same on relays that read
	// the same files, whatever their generation numbers are.
	ContentChecksum string `json:"contentChecksum"`
	// LastError is why the last pass failed; empty when it succeeded.
	LastError string `json:"lastError,omitempty"`
	// Objects lists the objects of the computed content: the files the relay serves from.
	Objects []FlagSourceObjectInfo `json:"objects"`
	// Invalid lists the flag set files that cannot be served as they are.
	Invalid []FlagSourceInvalidInfo `json:"invalid"`
	// Contested lists the names, API keys (as a hash) and public flag keys that several flag set files of one source claim
	// and none served before: none of those files is served for the claim until it is removed from all but one.
	Contested []FlagSourceContestedInfo `json:"contested,omitempty"`
	// IncompleteSources lists the places (a connection and a prefix) that the last pass could not list: their flag sets
	// stay exactly as they were.
	IncompleteSources []FlagSourceIncompleteInfo `json:"incompleteSources,omitempty"`
	// WaitingFor names the sources that a relay that is not ready yet still waits for (a connection and a prefix).
	WaitingFor []string `json:"waitingFor,omitempty"`
	// StartTimedOut says that flagSets.startTimeout ended the wait of the start: the relay is ready without the
	// sources of incompleteSources, and the API keys of their flag sets answer as unknown keys until they are listed.
	StartTimedOut bool `json:"startTimedOut,omitempty"`
	// Generation is the computed generation of this relay, not comparable between relays.
	Generation uint64 `json:"generation"`
	// Passes and Failures count the passes and the failed ones.
	Passes   uint64 `json:"passes"`
	Failures uint64 `json:"failures"`
	// FlagSets and Flags count what the last successful pass computed.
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

// FlagSourceObjectInfo is one object of the computed content.
type FlagSourceObjectInfo struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Connection string `json:"connection"`
	Key        string `json:"key"`
	Checksum   string `json:"checksum"`
	Size       int64  `json:"size"`
}

// FlagSourceInvalidInfo is a flag set file that cannot be served as it is.
type FlagSourceInvalidInfo struct {
	File   string `json:"file"`
	Reason string `json:"reason"`
	// KeptPrevious tells that the flag set serves its last good version.
	KeptPrevious bool `json:"keptPrevious"`
}
