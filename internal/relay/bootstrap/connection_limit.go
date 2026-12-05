package bootstrap

// RequestLimit is the setting that every connection to an object store has: it caps the requests the relay makes
// through the connection, whatever asks for them (the listings and the reads of the change source). A request over
// the cap is not
// made and is retried at the next poll. Unset or 0 means no cap.
type RequestLimit struct {
	MaxRequestsPerSecond *int `json:"maxRequestsPerSecond,omitempty" validate:"-" yaml:"maxRequestsPerSecond,omitempty"`
}
