package bootstrap

// FileConnection is a connection of type file: a directory that holds the flag set objects, for a
// volume that is mounted into the relay (a local copy, a shared file system).
type FileConnection struct {
	RequestLimit `yaml:",inline"`

	Type string `json:"type" jsonschema:"enum=file" validate:"-" yaml:"type"`
	// Path is the root directory. Object keys are resolved below it and can not leave it.
	Path string `json:"path,omitempty" validate:"-" yaml:"path,omitempty"`
}
