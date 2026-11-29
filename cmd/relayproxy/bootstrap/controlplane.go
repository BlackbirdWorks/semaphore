package bootstrap

// ControlPlane tells where the manifest lives and how it is polled.
type ControlPlane struct {
	Manifest   Manifest `json:"manifest,omitzero"  yaml:"manifest"`
	Connection string   `json:"connection"         yaml:"connection"`
	StateDir   string   `json:"stateDir,omitempty" yaml:"stateDir,omitempty"`
}

// Manifest locates and polls the manifest object.
type Manifest struct {
	PollInterval *Duration   `json:"pollInterval,omitempty" yaml:"pollInterval,omitempty"`
	Jitter       *float64    `json:"jitter,omitempty"       jsonschema:"minimum=0,exclusiveMaximum=1,default=0.1" yaml:"jitter,omitempty"`     //nolint:lll // struct tags can not be wrapped
	MaxObjects   *int        `json:"maxObjects,omitempty"   jsonschema:"minimum=1,default=20000"                  yaml:"maxObjects,omitempty"` //nolint:lll // struct tags can not be wrapped
	Signatures   *Signatures `json:"signatures,omitempty"   yaml:"signatures,omitempty"`
	Key          string      `json:"key,omitempty"          yaml:"key"`
	Channel      string      `json:"channel,omitempty"      jsonschema:"default=stable"                           yaml:"channel,omitempty"` //nolint:lll // struct tags can not be wrapped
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
