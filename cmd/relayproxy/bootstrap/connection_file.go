package bootstrap

// FileConnection is a connection of type file: a directory that holds the objects of the control plane, for a
// volume that is mounted into the relay (a local publish, a shared file system).
type FileConnection struct {
	Type string `json:"type" jsonschema:"enum=file" yaml:"type"`
	// Path is the root directory. Object keys are resolved below it and can not leave it.
	Path string `json:"path,omitempty" yaml:"path,omitempty"`
	// MaxRequestsPerSecond caps the requests the relay makes through this connection, whatever asks for them. A request
	// over the cap is not made and is retried at the next poll. Unset or 0 means no cap.
	MaxRequestsPerSecond *int `json:"maxRequestsPerSecond,omitempty" jsonschema:"minimum=0" yaml:"maxRequestsPerSecond,omitempty"`
}
