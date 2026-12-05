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
	// IncompleteSources lists the places (a connection and a prefix) that the last pass could not list: their flag sets
	// stay exactly as they were.
	IncompleteSources []FlagSourceIncompleteInfo `json:"incompleteSources,omitempty"`
	// WaitingFor names the sources whose first look has not ended (a connection and a prefix), at most ten: the relay
	// is not ready while it waits for them, and serves the flag sets of the other sources.
	WaitingFor []string `json:"waitingFor,omitempty"`
	// StartTimedOut says that the startTimeout ended the wait of the start: the relay is ready without the
	// sources of waitingFor, which are in incompleteSources, and the API keys of their flag sets answer as unknown keys
	// until they have loaded. It stays true for the rest of the process, also when they have.
	StartTimedOut bool `json:"startTimedOut,omitzero"`
	// RestoredUnconfirmed counts the flag sets restored from the cache directory that no source has confirmed yet.
	RestoredUnconfirmed int `json:"restoredUnconfirmed,omitzero"`
	// StartClaimMoves counts the names, API keys and public flag keys that moved from the file of a later source to the
	// file of an earlier one while the first pull was open.
	StartClaimMoves uint64 `json:"startClaimMoves,omitzero"`
	// Generation is the computed generation of this relay, not comparable between relays.
	Generation uint64 `json:"generation"`
	// Passes and Failures count the passes and the failed ones.
	Passes   uint64 `json:"passes"`
	Failures uint64 `json:"failures"`
	// PassesSeen counts the passes whose end the flag data has handled, its warnings included. It is at most Passes;
	// when the two are equal, nothing of the last pass is still being handled.
	PassesSeen uint64 `json:"passesSeen"`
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

// MongoDBWatchInfo is the change stream of one mongodb connection. A watch that fails never takes a flag away: the
// polling goes on and the last good state is kept.
type MongoDBWatchInfo struct {
	// Since is the time of the last change of State.
	Since time.Time `json:"since,omitzero"`
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// State is off (watch: false), starting, watching, retrying, polling-only (the server refuses it), not-available
	// (a standalone server has no change streams) or stopped.
	State string `json:"state"`
	// Reason says why the watch does not watch: forbidden, standalone or unavailable; empty while it watches.
	Reason string `json:"reason,omitempty"`
	// Events counts the events that asked for a pass of the polling.
	Events uint64 `json:"events"`
	// Streams counts the streams that were opened, the first one included.
	Streams uint64 `json:"streams"`
}

// KubernetesWatchInfo is the watch of one kubernetesConfigMap connection. A watch that fails never takes a flag away:
// the polling goes on and the last good state is kept.
type KubernetesWatchInfo struct {
	// Since is the time of the last change of State.
	Since time.Time `json:"since,omitzero"`
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// State is off (watch: false), starting, watching, retrying, polling-only (the API server refuses it) or stopped.
	State string `json:"state"`
	// Reason says why the watch does not watch: forbidden, unauthorized or unavailable; empty while it watches.
	Reason string `json:"reason,omitempty"`
	// Events counts the changes that asked for a pass of the polling.
	Events uint64 `json:"events"`
	// Streams counts the streams that were opened, the first one included.
	Streams uint64 `json:"streams"`
	// StaleReads counts the reads refused because the API server answered an older version of the ConfigMap than the
	// last one applied; the last good state was kept.
	StaleReads uint64 `json:"staleReads"`
	// InsecureTLS is true when the kubeconfig file of the connection turns the verification of the API server
	// certificate off (insecure-skip-tls-verify).
	InsecureTLS bool `json:"insecureTls"`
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
