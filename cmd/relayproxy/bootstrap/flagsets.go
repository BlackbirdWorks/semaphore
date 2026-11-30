package bootstrap

// FlagSets names where the flag set files live: the direct way of running, in which the relay finds the flag set
// files itself and computes its manifest (see docs/relay-proxy/direct-or-published.md). It excludes
// controlPlane.connection and controlPlane.manifest.
type FlagSets struct {
	// Sources are the places to look: a connection and a key prefix. Every YAML or JSON object below a prefix is a
	// flag set file.
	Sources []FlagSetSource `json:"sources" yaml:"sources"`
}

// FlagSetSource is one place that holds flag set files.
type FlagSetSource struct {
	// Connection names a connection of type s3 or file.
	Connection string `json:"connection" yaml:"connection"`
	// Prefix is a key prefix (a directory below the root of a file connection). Empty means the whole connection.
	Prefix string `json:"prefix,omitempty" yaml:"prefix,omitempty"`
}

// Direct tunes the polling of the direct way.
type Direct struct {
	PollInterval *Duration `json:"pollInterval,omitempty" yaml:"pollInterval,omitempty"`

	Jitter *float64 `json:"jitter,omitempty" jsonschema:"minimum=0,exclusiveMaximum=1,default=0.1" yaml:"jitter,omitempty"`

	MaxObjects *int `json:"maxObjects,omitempty" jsonschema:"minimum=1,default=20000" yaml:"maxObjects,omitempty"`

	// ClaimGrace is how long a flag set name or API key that its flag set file released (the file is gone, or no
	// longer claims it) stays reserved for that file before another file may take it. 0 turns it off.
	ClaimGrace *Duration `json:"claimGrace,omitempty" yaml:"claimGrace,omitempty"`
}
