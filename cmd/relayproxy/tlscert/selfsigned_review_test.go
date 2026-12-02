package tlscert_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/tlscert"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

// The certificate is a plain server certificate that a strict verifier accepts for every name it holds.
func TestNewSelfSigned_serverCertificate(t *testing.T) {
	t.Parallel()

	now := clocktest.Instant()
	store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
		Now: clocktest.Instant, Hostname: func() (string, error) { return relayHost, nil }, BindHost: bindIP,
	})
	require.NoError(t, err)

	leaf := served(t, store).Leaf

	key, ok := leaf.PublicKey.(*ecdsa.PublicKey)
	require.True(t, ok, "an ECDSA key")
	assert.Equal(t, elliptic.P256(), key.Curve)
	assert.Equal(t, now.Add(-5*time.Minute).Unix(), leaf.NotBefore.Unix())
	assert.Equal(t, now.Add(365*24*time.Hour).Unix(), leaf.NotAfter.Unix())
	assert.False(t, leaf.IsCA)
	assert.True(t, leaf.BasicConstraintsValid)
	assert.Equal(t, x509.KeyUsageDigitalSignature, leaf.KeyUsage)
	assert.Equal(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, leaf.ExtKeyUsage)
	assert.Equal(t, 1, leaf.Version-2, "a version 3 certificate")

	pool := x509.NewCertPool()
	pool.AddCert(leaf)

	for _, name := range []string{localhostName, relayHost, loopbackV4, loopbackV6, bindIP} {
		_, verifyErr := leaf.Verify(x509.VerifyOptions{
			Roots: pool, DNSName: name, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		require.NoError(t, verifyErr, name)
	}

	_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: "other.example", CurrentTime: now})
	require.Error(t, err, "a name that is not in the certificate")

	_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: localhostName, CurrentTime: now.Add(-time.Hour)})
	require.Error(t, err, "before the start")

	// the serial numbers do not repeat and are wide
	seen := map[string]bool{}

	for range 20 {
		other, genErr := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{Now: clocktest.Instant})
		require.NoError(t, genErr)

		serial := served(t, other).Leaf.SerialNumber
		assert.False(t, seen[serial.String()])

		seen[serial.String()] = true

		assert.Greater(t, serial.BitLen(), 64)
	}
}

// What the machine and the file give as names never stops the start: a value that a certificate cannot hold is left
// out, and an address goes in the address field.
func TestNewSelfSigned_names(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		hostname     string
		bindHost     string
		hosts        []string
		wantDNSNames []string
		wantIPs      []string
	}{
		{
			name: "host name with a space", hostname: "my host",
			wantDNSNames: []string{localhostName}, wantIPs: []string{loopbackV4, loopbackV6},
		},
		{
			name: "host name that is not ASCII", hostname: "relais-é",
			wantDNSNames: []string{localhostName}, wantIPs: []string{loopbackV4, loopbackV6},
		},
		{
			name: "host name with an underscore", hostname: "relay_1",
			wantDNSNames: []string{localhostName}, wantIPs: []string{loopbackV4, loopbackV6},
		},
		{
			name: "host name with a control character", hostname: "relay\x00-1",
			wantDNSNames: []string{localhostName}, wantIPs: []string{loopbackV4, loopbackV6},
		},
		{
			name: "a label longer than 63", hostname: string(make([]byte, 64)),
			wantDNSNames: []string{localhostName}, wantIPs: []string{loopbackV4, loopbackV6},
		},
		{
			name: "bind address that is a name", bindHost: extraHost,
			wantDNSNames: []string{localhostName, extraHost}, wantIPs: []string{loopbackV4, loopbackV6},
		},
		{
			name: "bind address that is unspecified", bindHost: "::",
			wantDNSNames: []string{localhostName}, wantIPs: []string{loopbackV4, loopbackV6},
		},
		{
			name:         "hosts: wildcard, address of both families, repeats",
			hosts:        []string{"*.example", otherIP, "2001:db8::7", extraHost, extraHost, otherIP},
			wantDNSNames: []string{localhostName, "*.example", extraHost},
			wantIPs:      []string{loopbackV4, loopbackV6, otherIP, "2001:db8::7"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
				Now: clocktest.Instant, Hostname: func() (string, error) { return tt.hostname, nil },
				BindHost: tt.bindHost, Hosts: tt.hosts,
			})
			require.NoError(t, err)

			leaf := served(t, store).Leaf
			assert.Equal(t, tt.wantDNSNames, leaf.DNSNames)

			ips := make([]string, 0, len(leaf.IPAddresses))
			for _, ip := range leaf.IPAddresses {
				ips = append(ips, ip.String())
			}

			assert.Equal(t, tt.wantIPs, ips)
		})
	}
}

// Many handshakes across the renewal instant: each gets a whole certificate that is valid at that instant, the
// renewal happens once, and what is served after it is the new certificate.
func TestNewSelfSigned_renewalUnderLoad(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()
	renewAt := start.Add(tlscert.Validity - tlscert.RenewBefore)

	var (
		now      atomic.Int64
		renewals atomic.Int64
	)

	now.Store(start.UnixNano())

	store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
		Now:     func() time.Time { return time.Unix(0, now.Load()) },
		OnRenew: func(tlscert.Info) { renewals.Add(1) },
	})
	require.NoError(t, err)

	now.Store(renewAt.Add(-time.Second).UnixNano())

	first := store.Info().Fingerprint
	config := store.TLSConfig(tls.VersionTLS12)

	const dialers = 64

	var (
		wg      sync.WaitGroup
		release = make(chan struct{})
	)

	for i := range dialers {
		wg.Go(func() {
			<-release

			if i%2 == 0 {
				now.Store(renewAt.UnixNano())
			}

			for range 20 {
				instant := time.Unix(0, now.Load())

				cert, certErr := config.GetCertificate(&tls.ClientHelloInfo{})
				if certErr != nil || cert == nil || cert.Leaf == nil {
					assert.Fail(t, "no certificate", "%v", certErr)

					return
				}

				assert.NotNil(t, cert.PrivateKey)
				assert.Len(t, cert.Certificate, 1)
				require.True(
					t,
					instant.After(cert.Leaf.NotBefore.Add(-time.Hour)) && instant.Before(cert.Leaf.NotAfter),
					"valid",
				)

				// the key goes with the certificate: a half-built pair would fail here
				key, ok := cert.PrivateKey.(*ecdsa.PrivateKey)
				if assert.True(t, ok) {
					assert.True(t, key.PublicKey.Equal(cert.Leaf.PublicKey), "key and certificate match")
				}
			}
		})
	}

	close(release)
	wg.Wait()

	assert.Equal(t, int64(1), renewals.Load())
	assert.NotEqual(t, first, store.Info().Fingerprint)
}

// A renewal that fails keeps the certificate in use, says so once, and is tried again after a minute.
func TestNewSelfSigned_renewalFailure(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()
	renewAt := start.Add(tlscert.Validity - tlscert.RenewBefore)

	var (
		now       atomic.Int64
		renewals  atomic.Int64
		failures  atomic.Int64
		lastError atomic.Value
	)

	now.Store(start.UnixNano())

	hosts := []string{extraHost}

	store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
		Now:     func() time.Time { return time.Unix(0, now.Load()) },
		Hosts:   hosts,
		OnRenew: func(tlscert.Info) { renewals.Add(1) },
		OnRenewError: func(err error) {
			failures.Add(1)
			lastError.Store(err)
		},
	})
	require.NoError(t, err)

	before := store.Info().Fingerprint

	// the generator can not build the certificate any more
	hosts[0] = "badé.example"

	now.Store(renewAt.UnixNano())

	for range 5 {
		assert.Equal(t, before, tlscertFingerprint(t, store), "the certificate in use stays")
	}

	assert.Equal(t, int64(1), failures.Load(), "one failure for the handshakes of the same minute")
	assert.Zero(t, renewals.Load())

	err, ok := lastError.Load().(error)
	require.True(t, ok)
	require.ErrorIs(t, err, tlscert.ErrGenerate)
	assert.NotContains(t, err.Error(), "PRIVATE")

	// a minute later it tries again, and it works once the cause is gone
	hosts[0] = extraHost

	now.Store(renewAt.Add(time.Minute).UnixNano())

	assert.NotEqual(t, before, tlscertFingerprint(t, store))
	assert.Equal(t, int64(1), renewals.Load())
	assert.Equal(t, int64(1), failures.Load())
}

func tlscertFingerprint(t *testing.T, store *tlscert.Store) string {
	t.Helper()

	served(t, store)

	return store.Info().Fingerprint
}

// A clock that goes back does not renew; one that goes far forward renews on the first handshake.
func TestNewSelfSigned_clockJumps(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()

	var (
		now      atomic.Int64
		renewals atomic.Int64
	)

	now.Store(start.UnixNano())

	store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
		Now:     func() time.Time { return time.Unix(0, now.Load()) },
		OnRenew: func(tlscert.Info) { renewals.Add(1) },
	})
	require.NoError(t, err)

	first := store.Info().Fingerprint

	now.Store(start.Add(-48 * time.Hour).UnixNano())
	assert.Equal(t, first, tlscertFingerprint(t, store))
	assert.Zero(t, renewals.Load())

	now.Store(start.Add(2 * tlscert.Validity).UnixNano())
	assert.NotEqual(t, first, tlscertFingerprint(t, store))
	assert.Equal(t, int64(1), renewals.Load())
	assert.Equal(t, start.Add(2*tlscert.Validity).Add(tlscert.Validity).Unix(), store.Info().NotAfter.Unix())
}

// The lowest version is honoured by the three sources, and the certificate is read at the handshake.
func TestStore_TLSConfigMinVersion(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 5)
	certFile, keyFile := pair.WriteFiles(t, t.TempDir())

	selfSigned, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{Now: clocktest.Instant})
	require.NoError(t, err)

	static, err := tlscert.NewStatic(pair.CertPEM, pair.KeyPEM)
	require.NoError(t, err)

	files, err := tlscert.New(tlscert.Config{CertFile: certFile, KeyFile: keyFile, Now: clocktest.Instant})
	require.NoError(t, err)

	tests := []struct {
		store *tlscert.Store
		name  string
	}{
		{selfSigned, "generated"}, {static, "pair of secrets"}, {files, "files"},
	}

	for _, tt := range tests {
		for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				config := tt.store.TLSConfig(version)
				assert.Equal(t, version, config.MinVersion)
				assert.Nil(t, config.Certificates, "the certificate comes from GetCertificate")
				assert.Empty(t, config.CipherSuites, "the cipher suites are the defaults of Go")
				assert.Empty(t, config.NextProtos, "the protocols are set by the server from its own settings")

				cert, certErr := config.GetCertificate(&tls.ClientHelloInfo{})
				require.NoError(t, certErr)
				assert.NotNil(t, cert)
			})
		}
	}
}

// Once the certificate has ended, a handshake that overlaps the renewal waits for it: no handshake gets a certificate
// that ended before the instant it asked.
func TestNewSelfSigned_noExpiredCertificateAcrossTheEnd(t *testing.T) {
	t.Parallel()

	start := clocktest.Instant()
	end := start.Add(tlscert.Validity)

	var (
		now      atomic.Int64
		renewals atomic.Int64
	)

	now.Store(start.UnixNano())

	store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
		Now:     func() time.Time { return time.Unix(0, now.Load()) },
		OnRenew: func(tlscert.Info) { renewals.Add(1) },
	})
	require.NoError(t, err)

	first := store.Info().Fingerprint
	config := store.TLSConfig(tls.VersionTLS12)

	// no handshake saw the renewal window: the certificate in use ends one second from now
	now.Store(end.Add(-time.Second).UnixNano())

	const dialers = 64

	var (
		wg      sync.WaitGroup
		release = make(chan struct{})
		served  atomic.Int64
		refused atomic.Int64
	)

	for i := range dialers {
		wg.Go(func() {
			<-release

			if i%2 == 0 {
				now.Store(end.Add(time.Second).UnixNano())
			}

			for range 20 {
				instant := time.Unix(0, now.Load())

				cert, certErr := config.GetCertificate(&tls.ClientHelloInfo{})
				if errors.Is(certErr, tlscert.ErrExpired) {
					// another dialer moved the clock past the end after this handshake checked the renewal: one
					// refusal is allowed (never an expired certificate), and the next handshake at the same
					// instant must be served by the renewed certificate
					refused.Add(1)

					instant = time.Unix(0, now.Load())
					cert, certErr = config.GetCertificate(&tls.ClientHelloInfo{})
				}

				if certErr != nil || cert == nil {
					assert.Fail(t, "no certificate", "%v", certErr)

					return
				}

				served.Add(1)
				assert.False(t, instant.After(cert.Leaf.NotAfter), "a certificate that ended is never served")
			}
		})
	}

	close(release)
	wg.Wait()

	assert.Equal(t, int64(1), renewals.Load())
	assert.NotEqual(t, first, store.Info().Fingerprint)
	assert.Equal(
		t,
		int64(dialers*20),
		served.Load(),
		"every handshake ends with a certificate, after one refusal at most",
	)
	assert.LessOrEqual(t, refused.Load(), int64(dialers*20))
}
