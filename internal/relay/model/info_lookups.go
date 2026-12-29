package model

// SegmentLookupCacheInfo is the answer cache of one lookup segment.
type SegmentLookupCacheInfo struct {
	// Connection and Name are names of the configuration.
	Connection string `json:"connection"`
	Name       string `json:"name"`
	// Breaker is the breaker of the segment as it runs: the settings of the bootstrap file and of the segment.
	Breaker SegmentBreakerInfo `json:"breaker"`
	// Entries is the number of cached answers.
	Entries int `json:"entries"`
}

// SegmentBreakerInfo is the settings in force of the circuit breaker of a lookup segment.
type SegmentBreakerInfo struct {
	// Cooldown is a duration as the bootstrap file writes it, "10s".
	Cooldown string `json:"cooldown,omitempty"`
	Failures int    `json:"failures,omitempty"`
	Enabled  bool   `json:"enabled"`
}
