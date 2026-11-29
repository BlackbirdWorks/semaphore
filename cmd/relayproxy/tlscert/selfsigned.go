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
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const (
	// Validity is how long a generated certificate is valid.
	Validity = 365 * 24 * time.Hour
	// RenewBefore is how long before its end a generated certificate is replaced, in memory, by a new one.
	RenewBefore = 30 * 24 * time.Hour

	// backdate is subtracted from the start of the validity, to absorb the clock skew of the clients.
	backdate     = 5 * time.Minute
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
	// Now is the clock, [clock.Now] when nil.
	Now func() time.Time
	// Hostname gives the host name of the machine, [os.Hostname] when nil; an error leaves the name out.
	Hostname func() (string, error)
	// BindHost is the host of the address of the listener; an IP address that is not the unspecified one is a name of
	// the certificate.
	BindHost string
	// Hosts are extra DNS names and IP addresses of the certificate.
	Hosts []string
	// OnRenew is called after a new certificate replaced the old one; it runs on a handshake, keep it short.
	OnRenew func(Info)
}

type generator struct {
	cfg SelfSignedConfig
}

// NewSelfSigned generates a certificate (ECDSA P-256, valid [Validity], for localhost, the loopback addresses, the
// host name, the bind address and the extra hosts) and returns the store that serves it. The first handshake after
// [RenewBefore] before its end replaces it by a new one. Nothing is written to disk.
func NewSelfSigned(cfg SelfSignedConfig) (*Store, error) {
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return clock.Now() }
	}

	if cfg.Hostname == nil {
		cfg.Hostname = os.Hostname
	}

	store := &Store{source: SourceSelfSigned, now: cfg.Now, gen: &generator{cfg: cfg}}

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

// renew replaces a generated certificate that is due. A failure keeps the certificate in use and is tried again at the
// next handshake.
func (s *Store) renew() {
	due := s.nextAt.Load()
	if s.now().UnixNano() < due || !s.mu.TryLock() {
		return
	}
	defer s.mu.Unlock()

	if s.nextAt.Load() != due {
		return
	}

	cert, err := s.gen.make()
	if err != nil {
		return
	}

	s.current.Store(cert)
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
	ips := []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}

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

	name, err := g.cfg.Hostname()
	if err == nil {
		add(name)
	}

	add(g.cfg.BindHost)

	for _, host := range g.cfg.Hosts {
		add(host)
	}

	return dns, ips
}
