package model

// LiveResponse is the body of /livez.
type LiveResponse struct {
	// Live is true while the process serves.
	Live bool `example:"true" json:"live"`
}

// ReadyResponse is the body of /readyz and /startupz. It never holds a key, a name or a credential.
type ReadyResponse struct {
	// State is set when ready: empty, serving or degraded.
	State string `example:"serving" json:"state,omitempty"`
	// Reason is set when not ready: starting, waiting-for-flag-sets, waiting-for-segment-stores or shutting-down.
	Reason string `example:"waiting-for-flag-sets" json:"reason,omitempty"`
	// Waiting names the sources (a connection and a prefix) that a relay in the state waiting-for-flag-sets still waits
	// for, at most ten.
	Waiting []string `example:"[\"team-a/flagsets/\"]" json:"waiting,omitempty"`
	// Ready is true when the relay is able to serve.
	Ready bool `example:"true" json:"ready"`
}
