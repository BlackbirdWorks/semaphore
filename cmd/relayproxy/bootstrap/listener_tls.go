package bootstrap

// TLS is the certificate of a listener. The files are read at start and again when they change, see the
// documentation of the bootstrap file.
type TLS struct {
	// CertFile is the path of the PEM certificate chain, the leaf first.
	CertFile string `json:"certFile" yaml:"certFile"`
	// KeyFile is the path of the PEM private key of the leaf.
	KeyFile string `json:"keyFile" yaml:"keyFile"`
	// MinVersion is the lowest TLS version accepted, "1.2" (default) or "1.3". Quote it in YAML.
	MinVersion string `json:"minVersion,omitempty" jsonschema:"enum=1.2,enum=1.3,default=1.2" yaml:"minVersion,omitempty"`
}
