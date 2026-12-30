package tlsroots

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
)

// ErrNoCertificate is the error of [Pool] for a bundle that holds no PEM certificate.
var ErrNoCertificate = errors.New("tlsroots: the bundle holds no PEM certificate")

// Pool returns the system roots plus the PEM certificates of bundle. A system that has no roots gives an empty pool to
// add to. It reports [ErrNoCertificate] when bundle holds no certificate.
func Pool(bundle []byte) (*x509.CertPool, error) {
	// An error of the system pool leaves it nil: the bundle alone is then the trust.
	//nolint:errcheck // nil pool falls back to empty cert pool
	pool, _ := x509.SystemCertPool()
	pool = cmp.Or(pool, x509.NewCertPool())

	if !pool.AppendCertsFromPEM(bundle) {
		return nil, ErrNoCertificate
	}

	return pool, nil
}

// CertificateDER returns the DER of the CERTIFICATE blocks of data, one after the other (DER holds its own length).
// Everything else in the file, such as a private key in a combined PEM file, is left out, so the result is safe to hash
// into a fingerprint.
func CertificateDER(data []byte) []byte {
	var der []byte

	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		if block.Type == "CERTIFICATE" {
			der = append(der, block.Bytes...)
		}
	}

	return der
}

// IsCertError reports whether err is a failed check of the certificate of the peer: an unknown authority, a name the
// certificate does not cover, or an invalid certificate (expired, not yet valid, wrong usage).
func IsCertError(err error) bool {
	return isAs[*tls.CertificateVerificationError](err) || isAs[x509.UnknownAuthorityError](err) ||
		isAs[x509.HostnameError](err) || isAs[x509.CertificateInvalidError](err)
}

// isAs reports whether err, or an error that it wraps, is an E.
func isAs[E error](err error) bool {
	_, ok := errors.AsType[E](err)

	return ok
}
