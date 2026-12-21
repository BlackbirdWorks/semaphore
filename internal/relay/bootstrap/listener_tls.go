package bootstrap

import (
	"fmt"
)

// TLS is the certificate of a listener. It has one source: a pair of files (read at start and again when they change),
// a pair of secrets (certificate and key as PEM from fromEnv or fromEnvB64, read at start; fromFile is refused, use
// certFile and keyFile), or none, which makes the relay generate a self-signed certificate in memory at start. See the
// documentation of the bootstrap file.
type TLS struct {
	// SelfSigned tunes the generated certificate; only without files and without cert and key.
	SelfSigned *SelfSigned `json:"selfSigned,omitzero" yaml:"selfSigned,omitempty"`
	// CertFile is the path of the PEM certificate chain, the leaf first.
	CertFile string `json:"certFile,omitempty" validate:"-" yaml:"certFile,omitempty"`
	// KeyFile is the path of the PEM private key of the leaf.
	KeyFile string `json:"keyFile,omitempty" validate:"-" yaml:"keyFile,omitempty"`
	// MinVersion is the lowest TLS version accepted, "1.2" (default) or "1.3". Quote it in YAML.
	MinVersion string `json:"minVersion,omitempty" validate:"oneof=1.2 1.3" yaml:"minVersion,omitempty"`

	// Cert is the PEM certificate chain, the leaf first, given as a secret reference (fromEnv or fromEnvB64). Needs key.
	Cert Secret `json:"cert,omitzero" yaml:"cert,omitempty"`
	// Key is the PEM private key of the leaf, given as a secret reference (fromEnv or fromEnvB64). Needs cert.
	Key Secret `json:"key,omitzero" yaml:"key,omitempty"`
}

// SelfSigned is the setting of the generated certificate.
type SelfSigned struct {
	// Hosts are DNS names and IP addresses added to the certificate, next to localhost, the loopback addresses, the host
	// name of the machine and the address the listener binds.
	Hosts []string `json:"hosts,omitempty" validate:"-" yaml:"hosts,omitempty"`
}

// String implements [fmt.Stringer]. A pointer to the block would print its fields by reflection, which skips the
// methods of a [Secret]: this keeps the cert and the key out of every verb.
func (t *TLS) String() string {
	if t == nil {
		return "<nil>"
	}

	return fmt.Sprintf("tls{certFile:%q keyFile:%q cert:%s key:%s minVersion:%q}",
		t.CertFile, t.KeyFile, t.Cert.ref(), t.Key.ref(), t.MinVersion)
}

// GoString implements [fmt.GoStringer].
func (t *TLS) GoString() string { return t.String() }
