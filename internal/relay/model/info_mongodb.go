package model

import "time"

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
	// Received counts the events that the server sent; it sends only those of the collections that the relay reads.
	Received uint64 `json:"received"`
	// InsecureTLS is true when the URI of the connection turns the verification of the server certificate off
	// (tlsInsecure or sslInsecure with TLS on).
	InsecureTLS bool `json:"insecureTls"`
}
