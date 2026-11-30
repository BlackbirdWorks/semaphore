package bootstrap

// ControlPlane tells where the manifest lives and how it is polled.
type ControlPlane struct {
	Manifest   Manifest `json:"manifest,omitzero"  yaml:"manifest"`
	Direct     Direct   `json:"direct,omitzero"    yaml:"direct,omitempty"`
	Connection string   `json:"connection"         yaml:"connection"`
	StateDir   string   `json:"stateDir,omitempty" yaml:"stateDir,omitempty"`
}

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
	Jitter       *float64  `json:"jitter,omitempty"       jsonschema:"minimum=0,exclusiveMaximum=1,default=0.1" yaml:"jitter,omitempty"`     //nolint:lll // struct tags can not be wrapped
	MaxObjects   *int      `json:"maxObjects,omitempty"   jsonschema:"minimum=1,default=20000"                  yaml:"maxObjects,omitempty"` //nolint:lll // struct tags can not be wrapped
}

// Manifest locates and polls the manifest object. Accelerator (eventAccelerator) makes the reader poll as soon as an S3
// notification says that the manifest changed; it is off when absent.
type Manifest struct {
	PollInterval *Duration         `json:"pollInterval,omitempty"     yaml:"pollInterval,omitempty"`
	Jitter       *float64          `json:"jitter,omitempty"           jsonschema:"minimum=0,exclusiveMaximum=1,default=0.1" yaml:"jitter,omitempty"`     //nolint:lll // struct tags can not be wrapped
	MaxObjects   *int              `json:"maxObjects,omitempty"       jsonschema:"minimum=1,default=20000"                  yaml:"maxObjects,omitempty"` //nolint:lll // struct tags can not be wrapped
	Signatures   *Signatures       `json:"signatures,omitempty"       yaml:"signatures,omitempty"`
	Accelerator  *EventAccelerator `json:"eventAccelerator,omitempty" yaml:"eventAccelerator,omitempty"`
	Key          string            `json:"key,omitempty"              yaml:"key"`
	Channel      string            `json:"channel,omitempty"          jsonschema:"default=stable"                           yaml:"channel,omitempty"` //nolint:lll // struct tags can not be wrapped
}

// EventAccelerator is the optional notification of a change of the manifest object: S3 sends an event notification
// to an SNS topic or straight to an SQS queue, and the queue is read here. The polling at pollInterval stays, whatever
// the queue does.
type EventAccelerator struct {
	// MinInterval is the window in which the notifications of a burst are one request, and the shortest time between
	// two requests it makes. Default 10s, from 1s to 1h.
	MinInterval *Duration `json:"minInterval,omitempty" yaml:"minInterval,omitempty"`
	// Connection names an sqs connection that sets queueUrl: the queue of this replica.
	Connection string `json:"connection" yaml:"connection"`
}

// Signatures turns the verification of the manifest signature on. The signature object is at the manifest key plus
// ".sig" (see docs/relay-proxy/manifest-signing.md).
type Signatures struct {
	// Keys are the trusted public keys, each with its id. Several keys make a rotation possible: publish with the
	// new key while both are trusted.
	Keys []TrustedKey `json:"keys,omitempty" yaml:"keys,omitempty"`
	// Required switches the verification on. Without it the keys are only checked for form and the signature
	// object is never requested.
	Required bool `json:"required,omitempty" yaml:"required,omitempty"`
}

// TrustedKey is one trusted ed25519 public key. Exactly one of PublicKey and PublicKeyFile is set.
type TrustedKey struct {
	// ID is the key id the publisher writes in its signatures: 1 to 64 characters of A-Z a-z 0-9 . _ -.
	ID string `json:"id" yaml:"id"`
	// PublicKey is the PEM (PKIX) text of the public key.
	PublicKey string `json:"publicKey,omitempty" yaml:"publicKey,omitempty"`
	// PublicKeyFile is the path of a file that holds the PEM (PKIX) public key.
	PublicKeyFile string `json:"publicKeyFile,omitempty" yaml:"publicKeyFile,omitempty"`
}
