package bootstrap

import (
	"net"
	"regexp"
	"slices"
	"strconv"
)

// maxSelfSignedHosts bounds tls.selfSigned.hosts.
const maxSelfSignedHosts = 32

// maxHostNameLength is the longest DNS name of a certificate.
const maxHostNameLength = 253

// hostNameRE is a DNS name of labels of at most 63 letters, digits and hyphens, with an optional wildcard first label.
var hostNameRE = regexp.MustCompile(
	`^(\*\.)?[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$`)

// listenerTLS checks the protocols and the tls block of one listener: h2 is TLS (with a pair, or self-signed when the
// listener gives none), h2c is cleartext and refuses both.
func (v *validator) listenerTLS(base string, listener *Listener) {
	withH2 := slices.Contains(listener.Protocols, ProtocolH2)

	for index, proto := range listener.Protocols {
		protoPath := base + ".protocols[" + strconv.Itoa(index) + "]"

		v.oneOf(protoPath, proto, ProtocolHTTP1, ProtocolH2C, ProtocolH2)

		if first := slices.Index(listener.Protocols, proto); first != index {
			v.failf(protoPath, ErrDuplicateName, "same protocol as protocols[%d]", first)
		}

		if proto == ProtocolH2C && (listener.TLS != nil || withH2) {
			v.failf(protoPath, ErrInvalidValue, "h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)")
		}
	}

	if listener.TLS == nil {
		return
	}

	v.tlsSource(base+".tls", listener.TLS)
	v.oneOf(base+".tls.minVersion", listener.TLS.MinVersion, TLSVersion12, TLSVersion13)
}

// tlsSource checks that the block has one source: files, cert and key, or neither (a generated certificate).
func (v *validator) tlsSource(base string, block *TLS) {
	files := block.CertFile != "" || block.KeyFile != ""
	refs := block.Cert.IsSet() || block.Key.IsSet()

	if files && refs {
		v.failf(base, ErrInvalidValue,
			"one source only: certFile and keyFile, or cert and key, or none for a self-signed certificate")
	}

	if (block.CertFile == "") != (block.KeyFile == "") {
		missing := "keyFile"
		if block.CertFile == "" {
			missing = "certFile"
		}

		v.failf(base+"."+missing, ErrMissingValue, "certFile and keyFile go together")
	}

	if block.Cert.IsSet() != block.Key.IsSet() {
		missing := "key"
		if !block.Cert.IsSet() {
			missing = "cert"
		}

		v.failf(base+"."+missing, ErrMissingValue, "cert and key go together")
	}

	v.secretRef(base+".cert", block.Cert)
	v.secretRef(base+".key", block.Key)

	if block.SelfSigned != nil {
		if files || refs {
			v.failf(base+".selfSigned", ErrInvalidValue, "only without certFile, keyFile, cert and key")
		}

		v.selfSignedHosts(base+".selfSigned.hosts", block.SelfSigned.Hosts)
	}
}

// secretRef checks tls.cert or tls.key. A fromFile reference is refused: a pair of files is certFile and keyFile,
// which the relay looks at again and reloads when they change; a secret is read once, at start, so the two file forms
// would behave differently.
func (v *validator) secretRef(path string, secret Secret) {
	if !secret.IsSet() {
		return
	}

	if secret.kind == secretFromFile {
		v.failf(path, ErrInvalidValue,
			"fromFile is not accepted here: use certFile and keyFile, which are read again when the files change")

		return
	}

	v.secret(path, secret)
}

func (v *validator) selfSignedHosts(path string, hosts []string) {
	if len(hosts) > maxSelfSignedHosts {
		v.failf(path, ErrInvalidValue, "expected at most %d hosts", maxSelfSignedHosts)

		return
	}

	for index, host := range hosts {
		if net.ParseIP(host) == nil && (len(host) > maxHostNameLength || !hostNameRE.MatchString(host)) {
			v.failf(path+"["+strconv.Itoa(index)+"]", ErrInvalidValue, "expected a DNS name or an IP address")
		}
	}
}
