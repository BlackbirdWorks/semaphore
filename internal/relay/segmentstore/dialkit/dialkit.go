// Package dialkit is what the dial packages of the kinds of segment store share: the TLS configuration of a
// connection, the class of a failed dial, and the bounds and timeouts of a connection. It names no client library, so
// that every kind (redisdial, valkeydial) uses the same code and no kind imports another.
package dialkit

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	// DefaultDialBound is the bound of one dial when timeouts.connect is unset: the default dial timeout of go-redis and
	// valkey-go.
	DefaultDialBound = 5 * time.Second
	// DefaultReadBound is the default read timeout of go-redis.
	DefaultReadBound = 3 * time.Second
)

var (
	// ErrCertificate is the class of a dial that failed because the certificate of the store was not verified (a CA that
	// did not sign it, a name that does not match, an expired certificate).
	ErrCertificate = errors.New("tls: the certificate of the store was not verified")
	// ErrCredentials is the class of a dial that failed because the store refused the login (NOAUTH, WRONGPASS,
	// NOPERM): a retry does not fix it without a change of the setting or of the ACL of the user.
	ErrCredentials = errors.New("the store refused the credentials")

	// ErrNoCertificate is returned for a CA bundle file that holds no certificate.
	ErrNoCertificate = errors.New("no certificate in the file")
)

// TLSEnabled reports whether the connection asks for TLS.
func TLSEnabled(cfg *bootstrap.StoreTLS) bool { return cfg != nil && cfg.Enable }

// TLSConfig is the TLS configuration of a connection that asks for TLS (see [TLSEnabled]). Its error is about the CA
// bundle file (a file that cannot be read, or [ErrNoCertificate]): the caller says so ("tls.caBundleFile: ...").
func TLSConfig(cfg *bootstrap.StoreTLS, secrets bootstrap.LoadOptions) (*tls.Config, error) {
	out := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}

	if cfg.CABundleFile != "" {
		read := secrets.ReadFile
		if read == nil {
			read = os.ReadFile
		}

		pem, err := read(cfg.CABundleFile)
		if err != nil {
			return nil, err
		}

		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}

		if !pool.AppendCertsFromPEM(pem) {
			return nil, ErrNoCertificate
		}

		out.RootCAs = pool
	}

	return out, nil
}

// DialClass reduces the error of a dial to its class, so that no address or certificate text reaches a log line: a
// certificate that was not verified is [ErrCertificate], anything else is unavailable, the sentinel that the provider
// of the kind uses for a store that cannot be reached.
func DialClass(err, unavailable error) error {
	var (
		verify  *tls.CertificateVerificationError
		unknown x509.UnknownAuthorityError
		host    x509.HostnameError
		invalid x509.CertificateInvalidError
	)

	if errors.As(err, &verify) || errors.As(err, &unknown) || errors.As(err, &host) || errors.As(err, &invalid) {
		return ErrCertificate
	}

	return unavailable
}

// Duration is the value of a duration setting, zero when it is unset.
func Duration(d *bootstrap.Duration) time.Duration {
	if d == nil {
		return 0
	}

	return time.Duration(*d)
}

// Bound is the duration setting d, or def when it is unset or not positive.
func Bound(d *bootstrap.Duration, def time.Duration) time.Duration {
	if v := Duration(d); v > 0 {
		return v
	}

	return def
}

// LookupTimeout is the timeout of one lookup call: the setting of the connection, 100ms when unset.
func LookupTimeout(d *bootstrap.Duration) time.Duration {
	if d == nil {
		return bootstrap.DefaultLookupTimeout
	}

	return time.Duration(*d)
}
