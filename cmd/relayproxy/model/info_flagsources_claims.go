package model

// FlagSourceContestedInfo is a claim that several flag set files make and none held before.
type FlagSourceContestedInfo struct {
	// Claim is what is claimed: a flag set name, the hash of an API key (never the key), or a public flag key.
	Claim string `json:"claim"`
	// Reason says that none of the files held the claim before.
	Reason string `json:"reason"`
	// Files are the flag set files that make the claim.
	Files []string `json:"files"`
}

// FlagSourceIncompleteInfo is a place that the last pass could not list.
type FlagSourceIncompleteInfo struct {
	// Source is the connection and the prefix.
	Source string `json:"source"`
	// Reason is one of unavailable, refused, unresolved.
	Reason string `json:"reason"`
	// Detail is bounded text about the failure.
	Detail string `json:"detail"`
}
