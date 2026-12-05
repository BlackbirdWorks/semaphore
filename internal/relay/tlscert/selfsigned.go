package tlscert

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	// Validity is how long a generated certificate is valid.
	Validity = 365 * 24 * time.Hour
	// RenewBefore is how long before its end a generated certificate is replaced, in memory, by a new one.
	RenewBefore = 30 * 24 * time.Hour

	// backdate is subtracted from the start of the validity, to absorb the clock skew of the clients.
	backdate = 5 * time.Minute
	// retryAfter is the time before a failed renewal is tried again.
	retryAfter   = time.Minute
	serialBits   = 128
	commonName   = "semaphore relay (self-signed)"
	organization = "Semaphore"
)

// Source says where the certificate of a listener comes from.
type Source string

const (
	// SourceFiles is a pair of PEM files, looked at again at an interval.
	SourceFiles Source = "files"
	// SourceEnv is a pair given as secrets (environment or file), read once at start.
	SourceEnv Source = "env"
	// SourceSelfSigned is a certificate generated at start, in memory, and renewed before it ends.
	SourceSelfSigned Source = "selfSigned"
)

// ErrExpired is the error of a handshake that finds the generated certificate ended and no replacement: the renewal
// failed, and a certificate that has ended is never served.
var ErrExpired = errors.New("tlscert: the generated certificate has expired and could not be renewed")

// ErrGenerate is wrapped by the error of the generation of a certificate. It never holds key material.
var ErrGenerate = errors.New("tlscert: cannot generate the certificate")

// Info describes the leaf certificate a store serves right now. It holds no private key.
type Info struct {
	// NotBefore and NotAfter are the validity of the certificate.
	NotBefore, NotAfter time.Time
	// Source says where the pair comes from.
	Source Source
	// Fingerprint is the SHA-256 of the DER certificate, in lower case hexadecimal.
	Fingerprint string
	// PEM is the certificate, public part only; set for a generated certificate, so that a client can pin it.
	PEM string
	// Names are the DNS names and the IP addresses of the certificate.
	Names []string
}

// SelfSignedConfig is what [NewSelfSigned] needs.
type SelfSignedConfig struct {
	// Now is the clock; nil is [clock.Now] for dates and [clock.Mono] for the pacing of a retry.
	Now      func() time.Time
	Hostname func() (string, error)
	OnRenew  func(Info)
	// OnRenewError is called when a renewal fails: the certificate in use stays, and the next try comes after a
	// minute. The error holds no key material.
	OnRenewError func(error)
	BindHost     string
	Hosts        []string
}

type generator struct {
	cfg SelfSignedConfig
}

// NewSelfSigned generates a certificate (ECDSA P-256, valid [Validity], for localhost, the loopback addresses, the
// host name, the bind address and the extra hosts) and returns the store that serves it. The first handshake after
// [RenewBefore] before its end replaces it by a new one. Nothing is written to disk.
func NewSelfSigned(cfg SelfSignedConfig) (*Store, error) {
	if cfg.Hostname == nil {
		cfg.Hostname = os.Hostname
	}

	store := &Store{source: SourceSelfSigned, now: cfg.Now}
	store.setClocks()

	cfg.Now = store.now
	store.gen = &generator{cfg: cfg}

	cert, err := store.gen.make()
	if err != nil {
		return nil, err
	}

	store.current.Store(cert)
	store.nextAt.Store(cert.Leaf.NotAfter.Add(-RenewBefore).UnixNano())

	return store, nil
}

// NewStatic returns the store of a pair that is read once and never looked at again (the env form).
func NewStatic(certPEM, keyPEM []byte) (*Store, error) {
	cert, err := parse(certPEM, keyPEM, "tls.cert", "tls.key")
	if err != nil {
		return nil, err
	}

	store := &Store{source: SourceEnv}
	store.current.Store(cert)

	return store, nil
}

// Info describes the certificate served now.
func (s *Store) Info() Info {
	// tls.X509KeyPair and the generator both set the parsed leaf
	leaf := s.current.Load().Leaf

	sum := sha256.Sum256(leaf.Raw)
	info := Info{
		NotBefore:   leaf.NotBefore,
		NotAfter:    leaf.NotAfter,
		Source:      s.source,
		Fingerprint: hex.EncodeToString(sum[:]),
		Names:       slices.Clone(leaf.DNSNames),
	}

	for _, ip := range leaf.IPAddresses {
		info.Names = append(info.Names, ip.String())
	}

	if s.source == SourceSelfSigned {
		info.PEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Raw}))
	}

	return info
}

// renew replaces a generated certificate that is due. A failure keeps the certificate in use and is tried again after
// [retryAfter]. Inside the renewal window the certificate in use is still valid: a handshake that finds a renewal
// running does not wait for it. Once the certificate has ended, the handshake waits for the renewal in progress.
func (s *Store) renew() {
	now := s.now()

	due := s.nextAt.Load()
	if now.UnixNano() < due || s.retrying() {
		return
	}

	if now.After(s.current.Load().Leaf.NotAfter) {
		s.mu.Lock()
		s.replace(due)
		s.mu.Unlock()

		return
	}

	if s.mu.TryLock() {
		s.replace(due)
		s.mu.Unlock()
	}
}

// retrying tells that a renewal failed less than [retryAfter] ago, on elapsed time.
func (s *Store) retrying() bool {
	until := s.retryAt.Load()

	return until != 0 && s.pace() < until
}

// replace makes the new certificate, unless another handshake did while this one waited for mu. It holds mu.
func (s *Store) replace(due int64) {
	if s.nextAt.Load() != due || s.retrying() {
		return
	}

	cert, err := s.gen.make()
	if err != nil {
		s.retryAt.Store(s.pace() + retryAfter.Nanoseconds())

		if s.gen.cfg.OnRenewError != nil {
			s.gen.cfg.OnRenewError(err)
		}

		return
	}

	s.current.Store(cert)
	s.retryAt.Store(0)
	s.nextAt.Store(cert.Leaf.NotAfter.Add(-RenewBefore).UnixNano())

	if s.gen.cfg.OnRenew != nil {
		s.gen.cfg.OnRenew(s.Info())
	}
}

func (g *generator) make() (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("%w: key: %w", ErrGenerate, err)
	}

	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), serialBits))
	if err != nil {
		return nil, fmt.Errorf("%w: serial number: %w", ErrGenerate, err)
	}

	now := g.cfg.Now()
	dns, ips := g.names()

	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: commonName, Organization: []string{organization}},
		NotBefore:             now.Add(-backdate),
		NotAfter:              now.Add(Validity),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  false,
		DNSNames:              dns,
		IPAddresses:           ips,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, fmt.Errorf("%w: certificate: %w", ErrGenerate, err)
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("%w: parse: %w", ErrGenerate, err)
	}

	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
}

// names is the DNS names and the addresses of the certificate, without duplicates.
func (g *generator) names() ([]string, []net.IP) {
	dns := []string{"localhost"}
	ips := []net.IP{net.ParseIP("127.0.0.1"), net.IPv6loopback}

	add := func(host string) {
		host = strings.TrimSpace(host)

		switch ip := net.ParseIP(host); {
		case host == "":
		case ip != nil:
			if !ip.IsUnspecified() && !slices.ContainsFunc(ips, ip.Equal) {
				ips = append(ips, ip)
			}
		case !slices.Contains(dns, host):
			dns = append(dns, host)
		}
	}

	// the host name and the bind address come from the machine and the file: a value that is not a name a certificate
	// can hold is left out, it must not stop the start
	name, err := g.cfg.Hostname()
	if err == nil && (net.ParseIP(strings.TrimSpace(name)) != nil || isDNSName(strings.TrimSpace(name))) {
		add(name)
	}

	if bind := strings.TrimSpace(g.cfg.BindHost); net.ParseIP(bind) != nil || isDNSName(bind) {
		add(bind)
	}

	for _, host := range g.cfg.Hosts {
		add(host)
	}

	return dns, ips
}

// dnsNameRE is a DNS name of labels of at most 63 letters, digits and hyphens.
var dnsNameRE = regexp.MustCompile(
	`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$`,
)

// isDNSName reports whether host is a DNS name that a certificate can hold.
func isDNSName(host string) bool {
	const maxLength = 253

	return len(host) <= maxLength && dnsNameRE.MatchString(host)
}
