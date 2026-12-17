package tlsroots

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"errors"
)

// ErrNoCertificate is the error of [Pool] for a bundle that holds no PEM certificate.
var ErrNoCertificate = errors.New("tlsroots: the bundle holds no PEM certificate")

// Pool returns the system roots plus the PEM certificates of pem. A system that has no roots gives an empty pool to add
// to. It reports [ErrNoCertificate] when pem holds no certificate.
func Pool(pem []byte) (*x509.CertPool, error) {
	// An error of the system pool leaves it nil: the bundle alone is then the trust.
	pool, _ := x509.SystemCertPool()
	pool = cmp.Or(pool, x509.NewCertPool())

	if !pool.AppendCertsFromPEM(pem) {
		return nil, ErrNoCertificate
	}

	return pool, nil
}

// IsCertError reports whether err is a failed check of the certificate of the peer: an unknown authority, a name the
// certificate does not cover, or an invalid certificate (expired, not yet valid, wrong usage).
func IsCertError(err error) bool {
	var (
		verify  *tls.CertificateVerificationError
		unknown x509.UnknownAuthorityError
		host    x509.HostnameError
		invalid x509.CertificateInvalidError
	)

	return errors.As(err, &verify) || errors.As(err, &unknown) || errors.As(err, &host) || errors.As(err, &invalid)
}
