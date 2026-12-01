package model

// FlagSourceIncompleteInfo is a place that the last pass could not list.
type FlagSourceIncompleteInfo struct {
	// Source is the connection and the prefix.
	Source string `json:"source"`
	// Reason is one of unavailable, refused, unresolved.
	Reason string `json:"reason"`
	// Detail is bounded text about the failure.
	Detail string `json:"detail"`
}
