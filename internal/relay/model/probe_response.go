package model

// LiveResponse is the body of /livez.
type LiveResponse struct {
	// Live is true while the process serves.
	Live bool `example:"true" json:"live"`
}

// ReadyResponse is the body of /readyz and /startupz. It holds a fixed word and a flag, nothing else: no key, name,
// path, count or error text. The sources a relay waits for are in /info (ops listener).
type ReadyResponse struct {
	// State is set when ready: empty, serving or degraded.
	State string `example:"serving" json:"state,omitempty"`
	// Reason is set when not ready: starting, waiting-for-flag-sets, flag-source-unread, waiting-for-segment-stores or
	// shutting-down.
	Reason string `example:"waiting-for-flag-sets" json:"reason,omitempty"`
	// Ready is true when the relay is able to serve.
	Ready bool `example:"true" json:"ready"`
}
